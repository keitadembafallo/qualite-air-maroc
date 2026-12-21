"""Mise à jour horaire (tâche planifiée Windows « QualiteAir-update ») : collecte puis chargement en base.

Usage : python update_hourly.py

1. collect_air_quality.py --update : nouvelles heures dans data/air_quality.csv. Un échec ici fait échouer
   la tâche.
2. load_to_postgres.py : chargement dans la base que lit le tableau de bord. Si PostgreSQL est injoignable
   (conteneur Docker arrêté), le chargement est sauté sans faire échouer la tâche ; le passage suivant
   recharge tout le CSV (upsert) et rattrape donc les heures manquées.

Chaque passage ajoute une ligne de compte rendu à logs/update_hourly.log.
"""

import os
import subprocess
import sys
from datetime import datetime

import psycopg2

from db import ROOT, connect

LOG = ROOT / "logs" / "update_hourly.log"


def log(message):
    LOG.parent.mkdir(exist_ok=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} {message}\n")
    print(message)


def run(script, *args):
    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    return subprocess.run([sys.executable, str(ROOT / script), *args], cwd=ROOT, env=env,
                          capture_output=True, text=True, encoding="utf-8", errors="replace")


def last_line(text):
    lines = text.strip().splitlines()
    return lines[-1] if lines else ""


def db_reachable():
    try:
        connect("admin").close()
        return True
    except psycopg2.OperationalError:
        return False


def main():
    collect = run("collect_air_quality.py", "--update")
    if collect.returncode != 0:
        log(f"ÉCHEC collecte (code {collect.returncode}) : {last_line(collect.stderr)}")
        return collect.returncode
    added = next((l for l in collect.stdout.splitlines() if "nouvelles lignes" in l), "?")
    log(f"collecte OK : {added.split(' ->')[0]}")

    if not db_reachable():
        log("base PostgreSQL injoignable (Docker arrêté ?) : chargement sauté, rattrapé au prochain passage")
        return 0
    load = run("load_to_postgres.py")
    if load.returncode != 0:
        log(f"ÉCHEC chargement (code {load.returncode}) : {last_line(load.stderr)}")
        return load.returncode
    log(f"chargement OK : {load.stdout.splitlines()[0]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
