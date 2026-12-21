"""Charge data/air_quality.csv dans le schéma en étoile PostgreSQL.

Usage : python load_to_postgres.py [--csv data/air_quality.csv]

Idempotent : le schéma est créé s'il manque, les mesures existantes sont mises à jour (upsert),
les partitions mensuelles sont créées à la demande, puis la vue matérialisée est rafraîchie.
Crée aussi le rôle de lecture seule du tableau de bord (voir sql/roles.sql), et recharge les agrégats
OpenAQ sauvegardés par bigdata/spark_process.py (data/openaq_*.csv) s'ils existent : une base recréée
(nouveau volume Docker) les retrouve sans relancer Spark.
"""

import argparse
import io
import os
import time

import pandas as pd
from psycopg2 import sql

from config import CITIES, POLLUTANTS
from db import ROOT, connect

DEFAULT_CSV = ROOT / "data" / "air_quality.csv"
OPENAQ_TABLES = {
    "openaq_journalier": ROOT / "data" / "openaq_journalier.csv",
    "openaq_mensuel_pays": ROOT / "data" / "openaq_mensuel_pays.csv",
}


def create_schema(cur):
    cur.execute((ROOT / "sql" / "schema.sql").read_text(encoding="utf-8"))


def setup_dashboard_role(cur):
    """Rôle de connexion en lecture seule ; le mot de passe vient du .env, jamais du code."""
    user, password = os.environ["DASHBOARD_DB_USER"], os.environ["DASHBOARD_DB_PASSWORD"]
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (user,))
    verb = "ALTER" if cur.fetchone() else "CREATE"
    cur.execute(sql.SQL(verb + " ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(user), sql.Literal(password)))
    template = (ROOT / "sql" / "roles.sql").read_text(encoding="utf-8")
    cur.execute(sql.SQL(template).format(
        role=sql.Identifier(user),
        db=sql.Identifier(os.environ["POSTGRES_DB"]),
    ))


def upsert_dimensions(cur):
    for name, (lat, lon) in CITIES.items():
        cur.execute(
            """INSERT INTO dim_ville (nom, latitude, longitude) VALUES (%s, %s, %s)
               ON CONFLICT (nom) DO UPDATE SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude""",
            (name, lat, lon),
        )
    for code, p in POLLUTANTS.items():
        cur.execute(
            """INSERT INTO dim_polluant (code, nom, unite, seuil_oms, periode_oms) VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (code) DO UPDATE SET nom = EXCLUDED.nom, unite = EXCLUDED.unite,
                   seuil_oms = EXCLUDED.seuil_oms, periode_oms = EXCLUDED.periode_oms""",
            (code, p["nom"], p["unite"], p["seuil_oms"], p["periode_oms"]),
        )


def copy_df(cur, df, table):
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, date_format="%Y-%m-%d %H:%M:%S")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv)", buf)


def load_time_dimension(cur, timestamps):
    t = pd.DataFrame({"horodatage": sorted(timestamps)})
    t["temps_id"] = t["horodatage"].dt.strftime("%Y%m%d%H").astype(int)
    t["jour"] = t["horodatage"].dt.date
    t["annee"] = t["horodatage"].dt.year
    t["mois"] = t["horodatage"].dt.month
    t["heure"] = t["horodatage"].dt.hour
    t["jour_semaine"] = t["horodatage"].dt.day_of_week + 1
    t["est_weekend"] = t["jour_semaine"] >= 6
    cur.execute("CREATE TEMP TABLE tmp_temps (LIKE dim_temps) ON COMMIT DROP")
    copy_df(cur, t, "tmp_temps")
    cur.execute("INSERT INTO dim_temps SELECT * FROM tmp_temps ON CONFLICT (temps_id) DO NOTHING")


def create_partitions(cur, timestamps):
    """Une partition par mois, fait_mesure_AAAA_MM, créée seulement si elle n'existe pas."""
    for month in sorted({ts.to_period("M") for ts in timestamps}):
        start, end = month.start_time, (month + 1).start_time
        name = f"fait_mesure_{month.year}_{month.month:02d}"
        cur.execute(sql.SQL(
            "CREATE TABLE IF NOT EXISTS {} PARTITION OF fait_mesure FOR VALUES FROM ({}) TO ({})"
        ).format(sql.Identifier(name), sql.Literal(str(start)), sql.Literal(str(end))))


def load_facts(cur, long_df):
    cur.execute("""CREATE TEMP TABLE tmp_mesure (ville TEXT, polluant TEXT, horodatage TIMESTAMP,
                   valeur DOUBLE PRECISION) ON COMMIT DROP""")
    copy_df(cur, long_df[["ville", "polluant", "horodatage", "valeur"]], "tmp_mesure")
    cur.execute("""
        INSERT INTO fait_mesure (temps_id, ville_id, polluant_id, horodatage, valeur)
        SELECT t.temps_id, v.ville_id, p.polluant_id, s.horodatage, s.valeur
        FROM tmp_mesure s
        JOIN dim_ville v    ON v.nom = s.ville
        JOIN dim_polluant p ON p.code = s.polluant
        JOIN dim_temps t    ON t.horodatage = s.horodatage
        ON CONFLICT (temps_id, ville_id, polluant_id, horodatage) DO UPDATE SET valeur = EXCLUDED.valeur
    """)
    return cur.rowcount


def load_openaq_aggregates(cur):
    """Remplace le contenu des tables OpenAQ par les CSV d'agrégats, quand ils existent."""
    loaded = {}
    for table, path in OPENAQ_TABLES.items():
        if path.exists():
            df = pd.read_csv(path)
            cur.execute(f"TRUNCATE {table}")
            copy_df(cur, df, table)
            loaded[table] = len(df)
    return loaded


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", default=DEFAULT_CSV)
    args = parser.parse_args()

    df = pd.read_csv(args.csv, parse_dates=["datetime_utc"])
    long_df = (df.melt(id_vars=["ville", "datetime_utc"], var_name="polluant", value_name="valeur")
                 .dropna(subset=["valeur"])
                 .rename(columns={"datetime_utc": "horodatage"}))
    timestamps = pd.DatetimeIndex(long_df["horodatage"].unique())

    start = time.perf_counter()
    with connect("admin") as conn, conn.cursor() as cur:
        create_schema(cur)
        upsert_dimensions(cur)
        load_time_dimension(cur, timestamps)
        create_partitions(cur, timestamps)
        n = load_facts(cur, long_df)
        cur.execute("REFRESH MATERIALIZED VIEW mv_moyennes_journalieres")
        openaq = load_openaq_aggregates(cur)
        setup_dashboard_role(cur)
        cur.execute("SELECT COUNT(*) FROM fait_mesure")
        total = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM mv_moyennes_journalieres")
        n_days = cur.fetchone()[0]
        cur.execute("""SELECT c.relname, COUNT(*) FROM fait_mesure f JOIN pg_class c ON c.oid = f.tableoid
                       GROUP BY c.relname ORDER BY c.relname""")
        partitions = cur.fetchall()
    conn.close()

    print(f"{n} mesures insérées ou mises à jour en {time.perf_counter() - start:.1f} s")
    print(f"fait_mesure : {total} lignes ; mv_moyennes_journalieres : {n_days} lignes")
    for name, count in partitions:
        print(f"  {name}: {count} lignes")
    if openaq:
        print("Agrégats OpenAQ rechargés : " + ", ".join(f"{t} {n} lignes" for t, n in openaq.items()))
    else:
        print("Pas d'agrégats OpenAQ (data/openaq_*.csv absents) : lancer bigdata/spark_process.py")


if __name__ == "__main__":
    main()
