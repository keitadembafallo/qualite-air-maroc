"""Traitement PySpark de l'extrait OpenAQ : CSV.gz bruts -> Parquet partitionné -> agrégats PostgreSQL.

Usage : python bigdata/spark_process.py [--no-db]

Étapes (durées et nombres de lignes enregistrés dans bigdata/stats_spark.json) :
  1. lecture des fichiers bigdata/raw/**/*.csv.gz et ajout du pays (bigdata/stations.csv) ;
  2. nettoyage : polluants seulement, valeurs manquantes ou négatives, doublons (capteur, heure),
     lignes hors du mois UTC de leur fichier ;
  3. écriture en Parquet partitionné par pays/annee/mois dans bigdata/parquet/ ;
  4. agrégats journaliers par station et mensuels par pays, relus depuis le Parquet, sauvegardés dans
     data/openaq_journalier.csv et data/openaq_mensuel_pays.csv ;
  5. chargement des agrégats dans PostgreSQL (tables openaq_journalier et openaq_mensuel_pays).
     load_to_postgres.py (donc le conteneur loader) les recharge aussi depuis ces CSV : une base recréée
     les retrouve sans relancer Spark.
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent))
RAW_DIR = str(HERE / "raw")
RAW_GLOB = str(HERE / "raw" / "locationid=*" / "year=*" / "month=*" / "*.csv.gz")
# Polluants conservés (l'archive contient aussi température, humidité, nombres de particules...)
POLLUTANTS = ["pm25", "pm10", "pm1", "no2", "o3", "so2", "co"]
PARQUET_DIR = str(HERE / "parquet")
STATIONS_CSV = str(HERE / "stations.csv")
STATS_JSON = HERE / "stats_spark.json"


def timed(stats, key):
    """Petit chronomètre : with timed(stats, 'etape'): ..."""
    class _T:
        def __enter__(self):
            self.t = time.perf_counter()

        def __exit__(self, *exc):
            stats[f"duree_{key}_s"] = round(time.perf_counter() - self.t, 1)
            print(f"  {key} : {stats[f'duree_{key}_s']} s")
    return _T()


def save_aggregates(daily, monthly):
    from load_to_postgres import OPENAQ_TABLES

    daily.to_csv(OPENAQ_TABLES["openaq_journalier"], index=False)
    monthly.to_csv(OPENAQ_TABLES["openaq_mensuel_pays"], index=False)


def to_postgres():
    from db import connect
    from load_to_postgres import load_openaq_aggregates

    with connect("admin") as conn, conn.cursor() as cur:
        cur.execute((HERE.parent / "sql" / "schema.sql").read_text(encoding="utf-8"))
        load_openaq_aggregates(cur)
    conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--no-db", action="store_true", help="ne pas charger les agrégats dans PostgreSQL")
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.master("local[*]").appName("openaq")
             .config("spark.driver.memory", "3g")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    stats = {}
    t_start = time.perf_counter()

    print("Lecture et nettoyage")
    with timed(stats, "lecture_nettoyage"):
        # basePath : Spark lit year=/month= du chemin comme colonnes (mois du fichier S3)
        raw = spark.read.option("header", True).option("basePath", RAW_DIR).csv(RAW_GLOB)
        stations = (spark.read.option("header", True).csv(STATIONS_CSV)
                    .select(F.col("location_id").cast("int"), "pays"))
        stats["fichiers_bruts"] = len(raw.inputFiles())
        stats["lignes_brutes"] = raw.count()
        clean = (raw
                 .select(F.col("location_id").cast("int"), F.col("sensors_id").cast("int"),
                         F.col("location").alias("station"),
                         F.to_timestamp("datetime").alias("horodatage"),
                         F.col("lat").cast("double").alias("latitude"), F.col("lon").cast("double").alias("longitude"),
                         F.col("parameter").alias("parametre"), F.coalesce("units", F.lit("?")).alias("unite"),
                         F.col("value").cast("double").alias("valeur"),
                         F.col("year").cast("int").alias("annee_fichier"), F.col("month").cast("int").alias("mois_fichier"))
                 .where(F.col("valeur").isNotNull() & (F.col("valeur") >= 0) & F.col("horodatage").isNotNull())
                 .where(F.col("parametre").isin(POLLUTANTS))
                 # Les fichiers journaliers suivent l'heure locale : on garde le mois UTC du dossier
                 .where((F.year("horodatage") == F.col("annee_fichier")) & (F.month("horodatage") == F.col("mois_fichier")))
                 .drop("annee_fichier", "mois_fichier")
                 .dropDuplicates(["sensors_id", "horodatage"])
                 .join(F.broadcast(stations), "location_id")
                 .withColumn("annee", F.year("horodatage"))
                 .withColumn("mois", F.month("horodatage")))

    print("Écriture Parquet")
    with timed(stats, "ecriture_parquet"):
        clean.write.mode("overwrite").partitionBy("pays", "annee", "mois").parquet(PARQUET_DIR)

    print("Agrégats (relus depuis le Parquet)")
    with timed(stats, "agregats"):
        data = spark.read.parquet(PARQUET_DIR)
        stats["lignes_parquet"] = data.count()
        daily = (data.groupBy("pays", "location_id", "parametre", F.to_date("horodatage").alias("jour"))
                 .agg(F.first("station").alias("station"), F.first("latitude").alias("latitude"),
                      F.first("longitude").alias("longitude"), F.first("unite").alias("unite"),
                      F.avg("valeur").alias("moyenne"), F.min("valeur").alias("minimum"),
                      F.max("valeur").alias("maximum"), F.count("*").alias("nb_mesures"))
                 .select("pays", "location_id", "station", "latitude", "longitude", "parametre", "unite",
                         "jour", "moyenne", "minimum", "maximum", "nb_mesures")
                 .toPandas())
        monthly = (data.groupBy("pays", "parametre", "unite", F.trunc("horodatage", "month").alias("mois"))
                   .agg(F.avg("valeur").alias("moyenne"),
                        F.percentile_approx("valeur", 0.95).alias("p95"),
                        F.countDistinct("location_id").alias("nb_stations"),
                        F.count("*").alias("nb_mesures"))
                   .orderBy("pays", "parametre", "mois")
                   .toPandas())
        stats["lignes_agregats_journaliers"] = len(daily)
        stats["lignes_agregats_mensuels"] = len(monthly)
        stats["lignes_par_pays"] = (data.groupBy("pays").count().toPandas()
                                    .set_index("pays")["count"].astype(int).to_dict())
    spark.stop()
    save_aggregates(daily, monthly)

    if not args.no_db:
        print("Chargement PostgreSQL")
        with timed(stats, "chargement_postgres"):
            to_postgres()

    stats["duree_totale_s"] = round(time.perf_counter() - t_start, 1)
    STATS_JSON.write_text(json.dumps(stats, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(stats, indent=2, ensure_ascii=False))
    print(monthly.to_string(index=False))


if __name__ == "__main__":
    main()
