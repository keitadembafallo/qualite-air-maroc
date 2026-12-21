"""Tableau de bord qualité de l'air (villes de config.py : Casablanca, Rabat, Marrakech, Tanger).

Lancement : streamlit run app/dashboard.py
Lit PostgreSQL avec le rôle en lecture seule ; si la base est injoignable, lit data/air_quality.csv.
"""

import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import forecast  # noqa: E402
from config import CITIES, POLLUTANTS  # noqa: E402
from db import ROOT, connect  # noqa: E402

CSV = ROOT / "data" / "air_quality.csv"
FORECASTS_CSV = ROOT / "data" / "cams_forecasts.csv"

st.set_page_config(page_title="Qualité de l'air Maroc", layout="wide")

LEGEND_TOP = dict(orientation="h", yanchor="bottom", y=1.02, x=0)


def query(sql, params=None):
    conn = connect("dashboard")
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [c.name for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=600)
def load_measures():
    """Mesures horaires au format large (une colonne par polluant) et source utilisée."""
    try:
        long_df = query("""
            SELECT v.nom AS ville, m.horodatage AS datetime_utc, p.code AS polluant, m.valeur
            FROM fait_mesure m
            JOIN dim_ville v ON v.ville_id = m.ville_id
            JOIN dim_polluant p ON p.polluant_id = m.polluant_id
        """)
        df = long_df.pivot_table(index=["ville", "datetime_utc"], columns="polluant", values="valeur").reset_index()
        df.columns.name = None
        source = "PostgreSQL (rôle en lecture seule)"
    except Exception as exc:  # base absente ou injoignable : repli sur le CSV
        df = pd.read_csv(CSV, parse_dates=["datetime_utc"])
        source = f"CSV local (base indisponible : {type(exc).__name__})"
    df["datetime_utc"] = pd.to_datetime(df["datetime_utc"])
    return df.sort_values(["ville", "datetime_utc"]), source


@st.cache_data(ttl=600)
def load_daily(df):
    """Moyennes journalières : vue matérialisée si la base répond, sinon calcul pandas."""
    try:
        daily = query("SELECT ville, polluant, jour, moyenne FROM mv_moyennes_journalieres")
        daily["moyenne"] = daily["moyenne"].astype(float)
    except Exception:
        daily = (df.melt(id_vars=["ville", "datetime_utc"], var_name="polluant", value_name="valeur")
                   .assign(jour=lambda d: d["datetime_utc"].dt.date)
                   .groupby(["ville", "polluant", "jour"], as_index=False)["valeur"].mean()
                   .rename(columns={"valeur": "moyenne"}))
    daily["jour"] = pd.to_datetime(daily["jour"])
    return daily


def who_daily_indicator(df, pollutant):
    """Valeur journalière comparable au seuil OMS : moyenne 24 h, ou maximum de la moyenne glissante 8 h (O3)."""
    out = []
    for city, g in df.groupby("ville"):
        s = g.set_index("datetime_utc")[pollutant]
        if POLLUTANTS[pollutant]["periode_oms"] == "8h":
            daily = s.rolling("8h", min_periods=6).mean().resample("D").max()
        else:
            daily = s.resample("D").mean()
        out.append(daily.rename(city))
    return pd.concat(out, axis=1)


@st.cache_resource(ttl=3600)
def cached_forecast(city, pollutant, last_ts):
    """Réentraînement (avec choix automatique du modèle) quand une nouvelle heure arrive."""
    s = forecast.hourly_series(measures, city, pollutant)
    return s, *forecast.select_and_forecast(s)


@st.cache_data(ttl=3600)
def cached_cams(city, pollutant):
    """Prévision CAMS en cours (Open-Meteo) ; hors ligne, dernière prévision archivée par la collecte."""
    try:
        return forecast.cams_forecast(city, pollutant, hours=48), "Open-Meteo, en direct"
    except Exception:
        if not FORECASTS_CSV.exists():
            return None, None
        f = pd.read_csv(FORECASTS_CSV, parse_dates=["emis_le", "datetime_utc"])
        f = f[f["ville"] == city]
        f = f[f["emis_le"] == f["emis_le"].max()]
        return f.set_index("datetime_utc")[pollutant], f"archivée, émise le {f['emis_le'].max():%d/%m %H:%M} UTC"


# ---------------------------------------------------------------------------------------------
measures, source = load_measures()

st.title(f"Qualité de l'air : {', '.join(CITIES)}")
st.caption(f"Source des données : {source}. Valeurs horaires du modèle CAMS servies par Open-Meteo, heures UTC. "
           f"Dernière heure : {measures['datetime_utc'].max():%d/%m/%Y %H:%M} UTC.")

with st.sidebar:
    st.header("Filtres")
    cities = st.multiselect("Villes", list(CITIES), default=list(CITIES))
    pollutant = st.selectbox("Polluant", list(POLLUTANTS), format_func=lambda c: POLLUTANTS[c]["nom"])
    dmin, dmax = measures["datetime_utc"].min().date(), measures["datetime_utc"].max().date()
    period = st.date_input("Période", (dmax - pd.Timedelta(days=30), dmax), min_value=dmin, max_value=dmax)
    granularity = st.radio("Pas de temps", ["Horaire", "Journalier"], horizontal=True)

if not cities or len(period) != 2:
    st.info("Choisissez au moins une ville et une période complète.")
    st.stop()

start, end = pd.Timestamp(period[0]), pd.Timestamp(period[1]) + pd.Timedelta(days=1)
info = POLLUTANTS[pollutant]
view = measures[measures["ville"].isin(cities) & (measures["datetime_utc"] >= start) & (measures["datetime_utc"] < end)]

tab_hist, tab_alert, tab_fc, tab_openaq = st.tabs(["Courbes", "Alertes OMS", "Prévision 24 h", "OpenAQ (big data)"])

with tab_hist:
    fig = go.Figure()
    if granularity == "Horaire":
        for city in cities:
            # Heures manquantes -> NaN : la courbe est coupée au lieu de relier ou de tomber à 0
            g = view[view["ville"] == city].set_index("datetime_utc")[pollutant].asfreq("h")
            fig.add_scatter(x=g.index, y=g, name=city, mode="lines")
    else:
        daily = load_daily(measures)
        d = daily[(daily["polluant"] == pollutant) & daily["ville"].isin(cities)
                  & (daily["jour"] >= start) & (daily["jour"] < end)]
        for city in cities:
            g = d[d["ville"] == city]
            fig.add_scatter(x=g["jour"], y=g["moyenne"], name=city, mode="lines+markers")
    if info["seuil_oms"]:
        fig.add_hline(y=info["seuil_oms"], line_dash="dash", line_color="red",
                      annotation_text=f"Seuil OMS {info['periode_oms']} : {info['seuil_oms']} {info['unite']}")
    fig.update_layout(height=450, yaxis_title=f"{info['nom']} ({info['unite']})", xaxis_title="UTC",
                      legend=LEGEND_TOP, margin=dict(t=60))
    st.plotly_chart(fig, width="stretch")
    if info["seuil_oms"]:
        st.caption("Le seuil OMS porte sur une moyenne 24 h (8 h pour l'ozone) : en horaire, il sert de repère visuel.")

with tab_alert:
    if not info["seuil_oms"]:
        st.info("L'indice européen n'a pas de seuil OMS ; choisissez un polluant.")
    else:
        indicator = who_daily_indicator(view, pollutant)
        indicator = indicator[[c for c in cities if c in indicator.columns]]
        last_full_day = measures["datetime_utc"].max().normalize() - pd.Timedelta(days=1)
        st.subheader(f"{info['nom']} : seuil OMS {info['seuil_oms']} {info['unite']} ({info['periode_oms']})")
        cols = st.columns(len(indicator.columns))
        for col, city in zip(cols, indicator.columns):
            latest = indicator[city].get(last_full_day)
            n_over = int((indicator[city] > info["seuil_oms"]).sum())
            with col:
                if latest is None or pd.isna(latest):
                    st.info(f"**{city}** : pas de donnée pour le {last_full_day:%d/%m}")
                elif latest > info["seuil_oms"]:
                    st.error(f"**{city}** : ALERTE, {latest:.1f} {info['unite']} le {last_full_day:%d/%m} "
                             f"({latest / info['seuil_oms']:.1f} fois le seuil)")
                else:
                    st.success(f"**{city}** : {latest:.1f} {info['unite']} le {last_full_day:%d/%m}, sous le seuil")
                st.metric("Jours au-dessus du seuil sur la période", f"{n_over} / {indicator[city].notna().sum()}")
        over = indicator[(indicator > info["seuil_oms"]).any(axis=1)]
        if not over.empty:
            over.index = over.index.strftime("%d/%m/%Y")
            over.index.name = "jour (UTC)"
            st.write("Jours de dépassement (valeur journalière OMS) :")
            st.dataframe(over.style.format(precision=1)
                         .highlight_between(left=info["seuil_oms"], right=None, color="#f8d0d0"),
                         width="stretch")

with tab_fc:
    c1, c2 = st.columns(2)
    fc_city = c1.selectbox("Ville", list(CITIES), key="fc_city")
    fc_pol = c2.selectbox("Polluant", [p for p in POLLUTANTS if p != "european_aqi"],
                          format_func=lambda c: POLLUTANTS[c]["nom"], key="fc_pol")
    with st.spinner("Entraînement du modèle..."):
        s, model_name, mae, n_hours, next24 = cached_forecast(fc_city, fc_pol, measures["datetime_utc"].max())
    cams, cams_source = cached_cams(fc_city, fc_pol)
    if cams is not None:  # mêmes heures que notre prévision
        cams = cams[(cams.index >= next24.index.min()) & (cams.index <= next24.index.max())]

    fig = go.Figure()
    recent = s[s.index > s.index.max() - pd.Timedelta(hours=72)]
    fig.add_scatter(x=recent.index, y=recent, name="Observé", line=dict(color="#222222"))
    fig.add_scatter(x=next24.index, y=next24, name=f"Notre prévision ({model_name.lower()})",
                    line=dict(color="#2471a3", width=2.5))
    if cams is not None and len(cams):
        fig.add_scatter(x=cams.index, y=cams, name=f"Prévision CAMS ({cams_source})",
                        line=dict(color="#e67e22", dash="dash"))
    if POLLUTANTS[fc_pol]["seuil_oms"]:
        fig.add_hline(y=POLLUTANTS[fc_pol]["seuil_oms"], line_dash="dash", line_color="red", annotation_text="Seuil OMS")
    fig.update_layout(height=450, yaxis_title=f"{POLLUTANTS[fc_pol]['unite']}", xaxis_title="UTC",
                      legend=LEGEND_TOP, margin=dict(t=60))
    st.plotly_chart(fig, width="stretch")
    st.caption(f"Modèle utilisé : **{model_name.lower()}**, MAE {mae:.2f} {POLLUTANTS[fc_pol]['unite']} sur les "
               f"{forecast.SELECTION_DAYS} derniers jours ({n_hours} h non vues à l'entraînement). Choisi automatiquement "
               "à chaque réentraînement entre régression linéaire et forêt aléatoire (plus petite MAE).")
    if cams is None or not len(cams):
        st.caption("Prévision CAMS indisponible (Open-Meteo injoignable et aucune prévision archivée pour ces heures).")
    else:
        st.caption("Prévision CAMS : modèle physique du service Copernicus, servi par Open-Meteo (tirets orange). "
                   "Comparaison chiffrée sur les heures passées : voir le README et le notebook.")
    st.caption("Les « observations » sont elles-mêmes des valeurs du modèle CAMS, pas des mesures de stations.")

with tab_openaq:
    try:
        monthly = query("SELECT * FROM openaq_mensuel_pays ORDER BY pays, parametre, mois")
    except Exception:
        monthly = pd.DataFrame()
    if monthly.empty:
        st.info("Aucun agrégat OpenAQ dans la base. Lancer bigdata/openaq_download.py puis bigdata/spark_process.py (voir README).")
    else:
        st.write("Moyennes mensuelles par pays des stations OpenAQ (agrégées avec PySpark) :")
        params = sorted(monthly["parametre"].unique())
        param = st.selectbox("Paramètre", params, index=params.index("pm25") if "pm25" in params else 0)
        m = monthly[monthly["parametre"] == param].copy()
        m["mois"] = pd.to_datetime(m["mois"]).dt.strftime("%Y-%m")
        m[["moyenne", "p95"]] = m[["moyenne", "p95"]].astype(float).round(1)
        fig = go.Figure()
        for country, g in m.groupby("pays"):
            fig.add_bar(x=g["mois"], y=g["moyenne"], name=country)
        fig.update_layout(height=380, barmode="group", yaxis_title=m["unite"].iloc[0], xaxis_type="category",
                          legend=LEGEND_TOP, margin=dict(t=60))
        st.plotly_chart(fig, width="stretch")
        st.dataframe(m, width="stretch", hide_index=True)
        st.caption("Le Maroc était demandé, mais aucune station OpenAQ marocaine n'était active dans l'échantillon "
                   "examiné. Les moyennes dépendent de l'emplacement des stations (souvent urbaines).")
