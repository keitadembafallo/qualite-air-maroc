"""Collecte horaire de la qualité de l'air (Open-Meteo / CAMS) pour les villes marocaines de config.py.

Usage :
    python collect_air_quality.py            # collecte complète des 92 derniers jours (écrase le CSV)
    python collect_air_quality.py --update   # ajoute uniquement les nouvelles heures au CSV existant

Avec --update, une ville ajoutée dans config.py mais absente du CSV reçoit tout l'historique, depuis la
première heure du CSV (comme les autres villes).

À chaque exécution, la prévision CAMS des heures à venir est aussi ajoutée à data/cams_forecasts.csv
(avec son heure d'émission) pour pouvoir l'évaluer plus tard face aux valeurs observées.
"""

import argparse
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

from config import CITIES, VARIABLES

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
MAX_PAST_DAYS = 92  # limite de l'API Open-Meteo Air Quality
REFILL_DAYS = 7  # --update redemande les heures manquantes de cette fenêtre

DEFAULT_OUTPUT = Path(__file__).parent / "data" / "air_quality.csv"
FORECAST_OUTPUT = Path(__file__).parent / "data" / "cams_forecasts.csv"


def fetch_city(city, lat, lon, past_days, forecast_days=3, start_date=None):
    """Interroge l'API pour une ville et renvoie un DataFrame (une ligne par heure, passé et prévision).

    Avec start_date, demande la période start_date -> aujourd'hui (au-delà de la limite de past_days)."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": ",".join(VARIABLES),
        "timezone": "UTC",
    }
    if start_date is None:
        params["past_days"] = past_days
        params["forecast_days"] = forecast_days  # jour en cours + 2 jours de prévision CAMS
    else:
        params["start_date"] = str(start_date)
        params["end_date"] = str(utc_now_hour().date())
    response = requests.get(API_URL, params=params, timeout=60)
    response.raise_for_status()
    hourly = response.json()["hourly"]

    df = pd.DataFrame(hourly).rename(columns={"time": "datetime_utc", **VARIABLES})
    df["datetime_utc"] = pd.to_datetime(df["datetime_utc"])
    df.insert(0, "ville", city)
    return df


def utc_now_hour():
    return pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None).floor("h")


def drop_invalid(df):
    """Retire les heures sans aucune valeur, et celles où toutes les variables valent 0.

    Le 14-15/12/2026, l'API a renvoyé par moments des réponses entièrement à 0 (y compris l'indice
    européen) : ce sont des données manquantes, pas des mesures. Les garder ferait tomber les courbes
    à 0 et fausserait les modèles."""
    cols = list(VARIABLES.values())
    df = df.dropna(subset=cols, how="all")
    return df[~(df[cols] == 0).all(axis=1)]


def clean(df):
    """Retire les heures futures (prévisions) et les heures invalides."""
    return drop_invalid(df[df["datetime_utc"] <= utc_now_hour()])


def forecast_part(df):
    """Heures futures (prévision CAMS), étiquetées avec l'heure d'émission."""
    now = utc_now_hour()
    df = drop_invalid(df[df["datetime_utc"] > now]).copy()
    df.insert(0, "emis_le", now)
    return df


def last_complete_hour(times):
    """Dernière heure avant le premier trou des REFILL_DAYS derniers jours (sinon dernière heure connue) :
    --update repart de là, ce qui remplit les heures manquantes ou invalides encore récentes."""
    times = pd.DatetimeIndex(times)
    end = times.max()
    expected = pd.date_range(end - pd.Timedelta(days=REFILL_DAYS), end, freq="h")
    missing = expected.difference(times)
    return missing.min() - pd.Timedelta(hours=1) if len(missing) else end


def collect(past_days, last_seen=None):
    """Collecte toutes les villes ; si last_seen est fourni, ne garde que les heures plus récentes.

    Renvoie (mesures passées, prévisions CAMS)."""
    frames, forecasts = [], []
    for city, (lat, lon) in CITIES.items():
        raw = fetch_city(city, lat, lon, past_days)
        df = clean(raw)
        if last_seen is not None and city in last_seen:
            df = df[df["datetime_utc"] > last_seen[city]]
        print(f"  {city}: {len(df)} heures récupérées")
        frames.append(df)
        forecasts.append(forecast_part(raw))
    return pd.concat(frames, ignore_index=True), pd.concat(forecasts, ignore_index=True)


def save_forecasts(forecasts, output=FORECAST_OUTPUT):
    """Ajoute l'instantané de prévision au fichier d'archive (une émission par heure au plus)."""
    if output.exists():
        old = pd.read_csv(output, parse_dates=["emis_le", "datetime_utc"])
        forecasts = pd.concat([old, forecasts], ignore_index=True)
    forecasts = drop_invalid(forecasts)
    forecasts = forecasts.drop_duplicates(subset=["emis_le", "ville", "datetime_utc"], keep="last")
    output.parent.mkdir(parents=True, exist_ok=True)
    forecasts.to_csv(output, index=False, date_format="%Y-%m-%d %H:%M")
    print(f"Prévision CAMS archivée -> {output} ({len(forecasts)} lignes)")


def save(df, output):
    output.parent.mkdir(parents=True, exist_ok=True)
    df = df.sort_values(["ville", "datetime_utc"]).reset_index(drop=True)
    df.to_csv(output, index=False, date_format="%Y-%m-%d %H:%M")


def main():
    parser = argparse.ArgumentParser(description="Collecte Open-Meteo Air Quality (CAMS).")
    parser.add_argument("--update", action="store_true",
                        help="ajoute seulement les nouvelles heures au CSV existant")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT,
                        help=f"chemin du CSV (défaut : {DEFAULT_OUTPUT})")
    args = parser.parse_args()

    if args.update and args.output.exists():
        existing = pd.read_csv(args.output, parse_dates=["datetime_utc"])
        n_before = len(existing)
        existing = drop_invalid(existing)
        if len(existing) < n_before:
            print(f"{n_before - len(existing)} heures invalides (toutes les variables à 0) retirées du CSV")
        last_seen = existing.groupby("ville")["datetime_utc"].agg(last_complete_hour).to_dict()
        oldest = min(last_seen.values()) if last_seen else None
        # Nombre de jours à redemander pour couvrir le trou depuis la dernière heure connue
        if oldest is None:
            past_days = MAX_PAST_DAYS
        else:
            gap = datetime.now(timezone.utc).replace(tzinfo=None) - oldest.to_pydatetime()
            past_days = min(MAX_PAST_DAYS, gap.days + 1)
        print(f"Mise à jour : reprise après {oldest} (dernière heure sans trou), requête sur {past_days} jour(s)")
        new, forecasts = collect(past_days, last_seen)
        # Villes ajoutées dans config.py : historique complet depuis la première heure du CSV
        start = existing["datetime_utc"].min().date()
        backfill = []
        for city in [c for c in CITIES if c not in last_seen]:
            lat, lon = CITIES[city]
            hist = clean(fetch_city(city, lat, lon, None, start_date=start))
            print(f"  {city} (nouvelle ville) : {len(hist)} heures d'historique depuis {start}")
            backfill.append(hist)
        combined = pd.concat([existing, *backfill, new], ignore_index=True)
        combined = combined.drop_duplicates(subset=["ville", "datetime_utc"], keep="last")
        save(combined, args.output)
        print(f"{len(combined) - len(existing)} nouvelles lignes ajoutées -> {args.output} ({len(combined)} lignes au total)")
    else:
        if args.update:
            print("Aucun CSV existant : collecte complète.")
        print(f"Collecte complète sur {MAX_PAST_DAYS} jours")
        df, forecasts = collect(MAX_PAST_DAYS)
        save(df, args.output)
        print(f"{len(df)} lignes écrites -> {args.output}")
    save_forecasts(forecasts)


if __name__ == "__main__":
    main()
