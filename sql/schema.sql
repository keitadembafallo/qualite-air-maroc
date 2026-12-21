-- Schéma en étoile de la qualité de l'air. Idempotent : peut être rejoué à chaque chargement.

-- Dimensions -------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_ville (
    ville_id  SMALLSERIAL PRIMARY KEY,
    nom       TEXT NOT NULL UNIQUE,
    pays      TEXT NOT NULL DEFAULT 'Maroc',
    latitude  DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_polluant (
    polluant_id SMALLSERIAL PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,      -- pm2_5, pm10, no2, o3, so2, co, european_aqi
    nom         TEXT NOT NULL,
    unite       TEXT NOT NULL,
    seuil_oms   DOUBLE PRECISION,          -- ligne directrice OMS 2021 (NULL pour l'indice)
    periode_oms TEXT                       -- '24h' ou '8h'
);

CREATE TABLE IF NOT EXISTS dim_temps (
    temps_id     INTEGER PRIMARY KEY,      -- AAAAMMJJHH, ex. 2026091100
    horodatage   TIMESTAMP NOT NULL UNIQUE, -- UTC
    jour         DATE NOT NULL,
    annee        SMALLINT NOT NULL,
    mois         SMALLINT NOT NULL,
    heure        SMALLINT NOT NULL,
    jour_semaine SMALLINT NOT NULL,        -- 1 = lundi ... 7 = dimanche (ISO)
    est_weekend  BOOLEAN NOT NULL
);

-- Faits : une valeur par ville, polluant et heure, partitionnée par mois -------------
-- horodatage duplique dim_temps.horodatage car la clé de partitionnement doit être une colonne
-- de la table et faire partie de la clé primaire.
CREATE TABLE IF NOT EXISTS fait_mesure (
    temps_id    INTEGER   NOT NULL REFERENCES dim_temps (temps_id),
    ville_id    SMALLINT  NOT NULL REFERENCES dim_ville (ville_id),
    polluant_id SMALLINT  NOT NULL REFERENCES dim_polluant (polluant_id),
    horodatage  TIMESTAMP NOT NULL,
    valeur      DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (temps_id, ville_id, polluant_id, horodatage)
) PARTITION BY RANGE (horodatage);

-- Les partitions mensuelles (fait_mesure_AAAA_MM) sont créées par load_to_postgres.py.
CREATE TABLE IF NOT EXISTS fait_mesure_defaut PARTITION OF fait_mesure DEFAULT;

-- Index ville/date : propagé automatiquement à chaque partition.
CREATE INDEX IF NOT EXISTS idx_mesure_ville_date ON fait_mesure (ville_id, horodatage);

-- Moyennes journalières ---------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_moyennes_journalieres AS
SELECT v.nom          AS ville,
       p.code         AS polluant,
       t.jour,
       AVG(m.valeur)  AS moyenne,
       MIN(m.valeur)  AS minimum,
       MAX(m.valeur)  AS maximum,
       COUNT(*)       AS nb_heures
FROM fait_mesure m
JOIN dim_ville v    ON v.ville_id = m.ville_id
JOIN dim_polluant p ON p.polluant_id = m.polluant_id
JOIN dim_temps t    ON t.temps_id = m.temps_id
GROUP BY v.nom, p.code, t.jour
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_journalier ON mv_moyennes_journalieres (ville, polluant, jour);

-- Agrégats OpenAQ produits par PySpark (étape big data) ----------------------------
CREATE TABLE IF NOT EXISTS openaq_journalier (
    pays        TEXT NOT NULL,
    location_id INTEGER NOT NULL,
    station     TEXT,
    latitude    DOUBLE PRECISION,
    longitude   DOUBLE PRECISION,
    parametre   TEXT NOT NULL,
    unite       TEXT,
    jour        DATE NOT NULL,
    moyenne     DOUBLE PRECISION,
    minimum     DOUBLE PRECISION,
    maximum     DOUBLE PRECISION,
    nb_mesures  INTEGER,
    PRIMARY KEY (location_id, parametre, jour)
);

CREATE TABLE IF NOT EXISTS openaq_mensuel_pays (
    pays        TEXT NOT NULL,
    parametre   TEXT NOT NULL,
    unite       TEXT,
    mois        DATE NOT NULL,
    moyenne     DOUBLE PRECISION,
    p95         DOUBLE PRECISION,
    nb_stations INTEGER,
    nb_mesures  BIGINT,
    PRIMARY KEY (pays, parametre, unite, mois)
);
