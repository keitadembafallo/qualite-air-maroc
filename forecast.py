"""Prévision à 24 h d'un polluant pour une ville : valeur de la veille, régression linéaire, forêt aléatoire.

Toutes les variables explicatives ont un décalage d'au moins 24 h : pour prévoir l'heure T on n'utilise
que des valeurs connues à T-24. Un seul modèle couvre donc les 24 prochaines heures d'un coup.
Utilisé par notebooks/prevision.ipynb et par le tableau de bord.
"""

import numpy as np
import pandas as pd
import requests
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error

from config import CITIES, VARIABLES

LAGS = [24, 25, 26, 48, 72, 168]
HORIZON = 24
MODELS = ["Valeur de la veille", "Régression linéaire", "Forêt aléatoire"]
CANDIDATES = ["Régression linéaire", "Forêt aléatoire"]  # modèles en lice pour le choix automatique
SELECTION_DAYS = 14


def hourly_series(df, city, pollutant):
    """Série horaire continue (index datetime_utc) ; les heures manquantes sont interpolées."""
    s = df[df["ville"] == city].set_index("datetime_utc")[pollutant].sort_index()
    s = s.asfreq("h")
    return s.interpolate(limit=6)


def make_features(s, index=None):
    """Variables explicatives pour les heures `index` (par défaut celles de la série)."""
    index = s.index if index is None else index
    full = s.reindex(s.index.union(index))
    X = pd.DataFrame(index=full.index)
    for lag in LAGS:
        X[f"lag_{lag}"] = full.shift(lag, freq="h").reindex(full.index)
    lagged = full.shift(HORIZON, freq="h").reindex(full.index)
    X["moy_24h_veille"] = lagged.rolling(24, min_periods=18).mean()
    X["moy_7j_veille"] = lagged.rolling(168, min_periods=120).mean()
    hour = X.index.hour
    X["heure_sin"] = np.sin(2 * np.pi * hour / 24)
    X["heure_cos"] = np.cos(2 * np.pi * hour / 24)
    X["weekend"] = (X.index.day_of_week >= 5).astype(int)
    return X.loc[index]


def fit_models(s):
    """Entraîne la régression linéaire et la forêt aléatoire sur toute la série."""
    X = make_features(s)
    data = X.assign(y=s).dropna()
    lin = LinearRegression().fit(data[X.columns], data["y"])
    rf = RandomForestRegressor(n_estimators=200, min_samples_leaf=3, random_state=0, n_jobs=-1)
    rf.fit(data[X.columns], data["y"])
    return {"Régression linéaire": lin, "Forêt aléatoire": rf}


def predict(models, s, index):
    X = make_features(s, index)
    out = pd.DataFrame(index=index)
    out["Valeur de la veille"] = X["lag_24"]
    for name, model in models.items():
        out[name] = model.predict(X)
    return out.clip(lower=0)


def scores(y_true, predictions):
    """MAE et RMSE de chaque colonne de `predictions` face à y_true (heures communes)."""
    rows = []
    for name in predictions.columns:
        pair = pd.concat([y_true, predictions[name]], axis=1, keys=["y", "p"]).dropna()
        if pair.empty:
            continue
        rows.append({
            "modèle": name,
            "MAE": mean_absolute_error(pair["y"], pair["p"]),
            "RMSE": mean_squared_error(pair["y"], pair["p"]) ** 0.5,
            "n_heures": len(pair),
        })
    return pd.DataFrame(rows).set_index("modèle")


def evaluate(s, test_days=14):
    """Découpage chronologique : entraînement avant, test sur les `test_days` derniers jours."""
    cut = s.index.max() - pd.Timedelta(days=test_days)
    models = fit_models(s[s.index <= cut])
    test_index = s.index[s.index > cut]
    preds = predict(models, s, test_index)
    return scores(s.loc[test_index], preds), preds, models


def forecast_next_24h(s):
    """Prévision des 24 heures qui suivent la dernière valeur connue."""
    models = fit_models(s)
    future = pd.date_range(s.index.max() + pd.Timedelta(hours=1), periods=HORIZON, freq="h")
    return predict(models, s, future)


def select_and_forecast(s, test_days=SELECTION_DAYS):
    """Choix automatique du modèle, refait à chaque réentraînement.

    La régression linéaire et la forêt aléatoire sont entraînées sans les `test_days` derniers jours, puis
    évaluées sur ces jours ; celle qui a la plus petite MAE est réentraînée sur toute la série et donne la
    prévision des 24 prochaines heures. Renvoie (nom du modèle, MAE, nombre d'heures évaluées, prévision)."""
    metrics, _, _ = evaluate(s, test_days)
    best = metrics.loc[CANDIDATES, "MAE"].idxmin()
    models = fit_models(s)
    future = pd.date_range(s.index.max() + pd.Timedelta(hours=1), periods=HORIZON, freq="h")
    prediction = predict({best: models[best]}, s, future)[best]
    return best, metrics.loc[best, "MAE"], int(metrics.loc[best, "n_heures"]), prediction


def cams_forecast(city, pollutant, hours=48):
    """Prévision CAMS en cours, lue en direct sur Open-Meteo (index UTC)."""
    lat, lon = CITIES[city]
    api_name = {v: k for k, v in VARIABLES.items()}[pollutant]
    r = requests.get(
        "https://air-quality-api.open-meteo.com/v1/air-quality",
        params={"latitude": lat, "longitude": lon, "hourly": api_name, "forecast_days": 3, "timezone": "UTC"},
        timeout=20,
    )
    r.raise_for_status()
    h = r.json()["hourly"]
    s = pd.Series(h[api_name], index=pd.to_datetime(h["time"]), name="Prévision CAMS", dtype=float)
    now = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("h")
    return s[(s.index > now) & (s.index <= now + pd.Timedelta(hours=hours))]


def cams_archived_scores(forecasts, observed, city, pollutant, s, min_lead=24, max_lead=48):
    """Compare, sur les heures déjà observées, les prévisions CAMS archivées émises entre min_lead et
    max_lead heures avant l'heure cible, avec nos trois modèles (qui n'utilisent que des valeurs à T-24 h).

    Une échéance courte n'a pas de sens : la valeur « observée » d'Open-Meteo pour l'heure T vient du
    dernier calcul CAMS, souvent le même que la prévision (erreur nulle). Renvoie None tant qu'aucune
    heure prévue au moins min_lead heures à l'avance n'a été observée."""
    f = forecasts[forecasts["ville"] == city].copy()
    f["echeance_h"] = (f["datetime_utc"] - f["emis_le"]).dt.total_seconds() / 3600
    f = f[(f["echeance_h"] >= min_lead) & (f["echeance_h"] <= max_lead)]
    # Pour chaque heure cible, la prévision émise le plus tard tout en respectant min_lead
    f = f.sort_values("emis_le").drop_duplicates("datetime_utc", keep="last").set_index("datetime_utc")
    target = observed[observed["ville"] == city].set_index("datetime_utc")[pollutant]
    common = f.index.intersection(target.dropna().index)
    if len(common) == 0:
        return None
    cut = f.loc[common, "emis_le"].min()
    models = fit_models(s[s.index <= cut])
    preds = predict(models, s, common)
    preds["Prévision CAMS"] = f.loc[common, pollutant]
    return scores(target.loc[common], preds)
