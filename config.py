"""Paramètres partagés par la collecte, la base, le tableau de bord et la prévision."""

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}

# Nom de la variable dans l'API Open-Meteo -> nom de colonne dans le CSV
VARIABLES = {
    "pm2_5": "pm2_5",
    "pm10": "pm10",
    "nitrogen_dioxide": "no2",
    "ozone": "o3",
    "sulphur_dioxide": "so2",
    "carbon_monoxide": "co",
    "european_aqi": "european_aqi",
}

# Lignes directrices OMS 2021 (valeurs à court terme). L'ozone se juge sur la moyenne glissante 8 h,
# les autres polluants sur la moyenne journalière. L'indice européen n'a pas de seuil OMS.
POLLUTANTS = {
    "pm2_5": {"nom": "Particules fines PM2.5", "unite": "µg/m³", "seuil_oms": 15, "periode_oms": "24h"},
    "pm10": {"nom": "Particules PM10", "unite": "µg/m³", "seuil_oms": 45, "periode_oms": "24h"},
    "no2": {"nom": "Dioxyde d'azote NO2", "unite": "µg/m³", "seuil_oms": 25, "periode_oms": "24h"},
    "o3": {"nom": "Ozone O3", "unite": "µg/m³", "seuil_oms": 100, "periode_oms": "8h"},
    "so2": {"nom": "Dioxyde de soufre SO2", "unite": "µg/m³", "seuil_oms": 40, "periode_oms": "24h"},
    "co": {"nom": "Monoxyde de carbone CO", "unite": "µg/m³", "seuil_oms": 4000, "periode_oms": "24h"},
    "european_aqi": {"nom": "Indice européen EAQI", "unite": "indice", "seuil_oms": None, "periode_oms": None},
}
