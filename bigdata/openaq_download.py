"""Téléchargement d'un extrait de l'archive OpenAQ (s3://openaq-data-archive, accès anonyme).

Usage : python bigdata/openaq_download.py [--countries MA,ES,PT,FR] [--months 2026-09,2026-10,2026-11]
                                          [--per-country 25] [--max-scan 8000]

L'archive est rangée par station (records/csv.gz/locationid=X/year=AAAA/month=MM/location-X-AAAAMMJJ.csv.gz)
et ne contient pas le pays. Le script :
  1. liste les stations, les parcourt dans un ordre aléatoire fixe et lit un fichier de chacune pour
     obtenir ses coordonnées ; le pays est déduit hors ligne (reverse_geocoder, ville GeoNames la plus proche) ;
  2. garde jusqu'à --per-country stations actives par pays demandé (bigdata/stations.csv) ;
  3. télécharge leurs fichiers journaliers des mois demandés dans bigdata/raw/ (en gardant l'arborescence S3).
Équivalent en ligne de commande : aws s3 cp --no-sign-request --recursive s3://openaq-data-archive/records/csv.gz/locationid=X/year=2026/month=10/ ...
"""

import argparse
import csv
import gzip
import io
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import reverse_geocoder
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

BUCKET = "openaq-data-archive"
PREFIX = "records/csv.gz/"
HERE = Path(__file__).parent
RAW_DIR = HERE / "raw"
STATIONS_CSV = HERE / "stations.csv"
STATS_JSON = HERE / "stats_download.json"

s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED, max_pool_connections=32,
                                      retries={"max_attempts": 8, "mode": "adaptive"}))


def list_location_ids():
    ids = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX, Delimiter="/"):
        for p in page.get("CommonPrefixes", []):
            name = p["Prefix"].removeprefix(PREFIX).rstrip("/")
            if name.startswith("locationid=") and name[11:].isdigit():  # ignore les autres dossiers
                ids.append(int(name[11:]))
    return ids


def month_prefix(location_id, month):
    year, mm = month.split("-")
    return f"{PREFIX}locationid={location_id}/year={year}/month={mm}/"


def probe(location_id, month):
    """Coordonnées et nom de la station si elle a des données ce mois-ci, sinon None."""
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=month_prefix(location_id, month), MaxKeys=1)
    if resp.get("KeyCount", 0) == 0:
        return None
    body = s3.get_object(Bucket=BUCKET, Key=resp["Contents"][0]["Key"])["Body"].read()
    rows = csv.DictReader(io.StringIO(gzip.decompress(body).decode("utf-8")))
    first = next(rows, None)
    if first is None or not first.get("lat"):
        return None
    return {"location_id": location_id, "station": first["location"],
            "latitude": float(first["lat"]), "longitude": float(first["lon"])}


CACHE_FIELDS = ["location_id", "actif", "station", "latitude", "longitude", "pays", "ville_proche"]


FAILED = "échec"


def with_retries(func, *args, tries=4):
    """Réessaie après une coupure réseau (fréquentes sur une connexion domestique)."""
    for attempt in range(tries):
        try:
            return func(*args)
        except (BotoCoreError, ClientError, OSError) as exc:
            if attempt == tries - 1:
                print(f"    abandon après {tries} essais : {type(exc).__name__} {args}")
                return FAILED
            time.sleep(2 ** attempt)


def probe_batch(pool, batch, month, cache_path):
    """Sonde les stations d'un lot et ajoute le résultat (actives ou non) au cache CSV.
    Les stations en échec réseau ne sont pas mises en cache : elles seront retentées à la relance."""
    results = list(pool.map(lambda i: with_retries(probe, i, month), batch))
    batch = [i for i, r in zip(batch, results) if r is not FAILED]
    stations = [r for r in results if r is not FAILED]
    active = [s for s in stations if s]
    geo = reverse_geocoder.search([(s["latitude"], s["longitude"]) for s in active], mode=1, verbose=False) if active else []
    geo_by_id = {s["location_id"]: g for s, g in zip(active, geo)}
    rows = []
    for location_id, s in zip(batch, stations):
        if s:
            g = geo_by_id[location_id]
            rows.append({**s, "actif": 1, "pays": g["cc"], "ville_proche": g["name"]})
        else:
            rows.append({"location_id": location_id, "actif": 0})
    new_file = not cache_path.exists()
    with cache_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CACHE_FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerows(rows)
    return rows


def discover(countries, probe_month, per_country, max_scan, workers):
    """Parcourt les stations dans un ordre aléatoire fixe ; les sondages sont mis en cache
    (bigdata/probe_cache_AAAA-MM.csv) pour qu'une relance ne refasse pas les requêtes."""
    ids = with_retries(list_location_ids)
    if ids is FAILED:
        raise SystemExit("Impossible de lister les stations de l'archive (réseau).")
    print(f"{len(ids)} stations dans l'archive ; recherche de {per_country} stations actives par pays {countries}")
    random.Random(42).shuffle(ids)
    cache_path = HERE / f"probe_cache_{probe_month}.csv"
    cache = {}
    if cache_path.exists():
        with cache_path.open(encoding="utf-8") as f:
            cache = {int(r["location_id"]): r for r in csv.DictReader(f)}
    found = {c: [] for c in countries}
    scanned = 0
    with ThreadPoolExecutor(workers) as pool:
        while scanned < min(max_scan, len(ids)) and any(len(v) < per_country for v in found.values()):
            batch = ids[scanned:scanned + 400]
            scanned += len(batch)
            todo = [i for i in batch if i not in cache]
            if todo:
                cache.update({int(r["location_id"]): r for r in probe_batch(pool, todo, probe_month, cache_path)})
            for i in batch:
                r = cache.get(i)
                if r is None:  # échec réseau, retenté à la prochaine exécution
                    continue
                if str(r["actif"]) == "1" and r["pays"] in found and len(found[r["pays"]]) < per_country:
                    found[r["pays"]].append({k: r[k] for k in CACHE_FIELDS if k != "actif"})
            print(f"  {scanned} stations examinées : " + ", ".join(f"{c}={len(v)}" for c, v in found.items()))
    return [s for v in found.values() for s in v], scanned


def download_month(location_id, month):
    """Télécharge les fichiers d'une station pour un mois ; renvoie (nb fichiers, octets)."""
    n, size = 0, 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=month_prefix(location_id, month)):
        for obj in page.get("Contents", []):
            target = RAW_DIR / obj["Key"].removeprefix(PREFIX)
            if not (target.exists() and target.stat().st_size == obj["Size"]):
                target.parent.mkdir(parents=True, exist_ok=True)
                s3.download_file(BUCKET, obj["Key"], str(target))
            n, size = n + 1, size + obj["Size"]
    return n, size


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--countries", default="MA,ES,PT,FR", help="codes pays ISO à 2 lettres")
    parser.add_argument("--months", default="2026-09,2026-10,2026-11")
    parser.add_argument("--per-country", type=int, default=25)
    parser.add_argument("--max-scan", type=int, default=8000, help="nombre maximal de stations examinées")
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--reuse-stations", action="store_true", help="réutiliser bigdata/stations.csv")
    args = parser.parse_args()
    countries, months = args.countries.split(","), args.months.split(",")

    t0 = time.perf_counter()
    if args.reuse_stations and STATIONS_CSV.exists():
        with STATIONS_CSV.open(encoding="utf-8") as f:
            stations = list(csv.DictReader(f))
        scanned = None
    else:
        stations, scanned = discover(countries, months[len(months) // 2], args.per_country, args.max_scan, args.workers)
        with STATIONS_CSV.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(stations[0]))
            writer.writeheader()
            writer.writerows(stations)
    t1 = time.perf_counter()
    print(f"{len(stations)} stations retenues -> {STATIONS_CSV} ({t1 - t0:.0f} s)")

    # Un mois en échec est simplement repris à la relance (les fichiers déjà complets sont sautés).
    tasks = [(int(s["location_id"]), m) for s in stations for m in months]
    with ThreadPoolExecutor(args.workers) as pool:
        results = list(pool.map(lambda t: with_retries(download_month, *t), tasks))
    failed = sum(r is FAILED for r in results)
    results = [r for r in results if r is not FAILED]
    n_files, n_bytes = sum(r[0] for r in results), sum(r[1] for r in results)
    t2 = time.perf_counter()
    print(f"{n_files} fichiers ({n_bytes / 1e6:.1f} Mo compressés) dans {RAW_DIR} ({t2 - t1:.0f} s)"
          + (f" ; {failed} station-mois en échec, relancer avec --reuse-stations" if failed else ""))

    STATS_JSON.write_text(json.dumps({
        "pays": countries, "mois": months, "stations_examinees": scanned, "stations_retenues": len(stations),
        "stations_par_pays": {c: sum(1 for s in stations if s["pays"] == c) for c in countries},
        "fichiers": n_files, "octets_compresses": n_bytes, "station_mois_en_echec": failed,
        "duree_decouverte_s": round(t1 - t0, 1), "duree_telechargement_s": round(t2 - t1, 1),
    }, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
