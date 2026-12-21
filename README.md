# Plateforme qualité de l'air : Casablanca, Rabat, Marrakech, Tanger

Projet personnel : collecte des données de qualité de l'air (modèle CAMS via Open-Meteo), stockage dans
PostgreSQL, tableau de bord Streamlit avec alertes OMS, prévision à 24 h, et traitement big data d'un extrait
de l'archive OpenAQ avec PySpark.

**Projet terminé le 21/12/2026.** Données collectées du 11/09/2026 00 h au 21/12/2026 21 h UTC (4 villes ×
2 446 heures, 9 784 lignes, aucune heure manquante). Résultats finaux : voir « Résultats finaux » plus bas.

## Aperçu

Tableau de bord sur les données finales (base PostgreSQL, dernière heure : 21/12/2026 21 h UTC). Captures
prises le 21/12/2026 avec les filtres par défaut : 4 villes, PM2.5, 30 derniers jours.

**Courbes** : PM2.5 horaire des quatre villes et seuil OMS de 24 h.

![Onglet Courbes : PM2.5 horaire des quatre villes](docs/captures/1_courbes_pm25.png)

**Alertes OMS** : valeur du dernier jour complet par ville, jours au-dessus du seuil sur la période, tableau des dépassements.

![Onglet Alertes OMS : PM2.5 par ville et jours de dépassement](docs/captures/2_alertes_oms_pm25.png)

**Prévision 24 h** : observé des 72 dernières heures, notre prévision (modèle choisi automatiquement, ici la
régression linéaire) et prévision CAMS d'Open-Meteo en tirets orange (PM2.5, Casablanca).

![Onglet Prévision 24 h : notre prévision et la prévision CAMS](docs/captures/3_prevision_24h_cams.png)

**OpenAQ (big data)** : moyennes mensuelles par pays des stations OpenAQ, agrégées avec PySpark.

![Onglet OpenAQ : moyennes mensuelles de PM2.5 par pays](docs/captures/4_openaq_big_data.png)

## Lancement en une commande

Prérequis : Docker Desktop.

```bash
copy .env.example .env      # Windows (Linux/macOS : cp) ; puis remplacer les mots de passe
docker compose up --build
```

Puis ouvrir http://localhost:8501. La commande démarre PostgreSQL, met à jour le CSV depuis Open-Meteo
(ou garde le CSV existant hors ligne), le charge dans la base avec les agrégats OpenAQ sauvegardés
(`data/openaq_*.csv`, produits par `bigdata/spark_process.py`), puis lance le tableau de bord.

Attention, depuis la fin de la collecte : le service `loader` lance `collect_air_quality.py --update`, qui
ajoute au CSV les heures postérieures au 21/12/2026. Pour garder le jeu de données final tel quel, lancer
plutôt la base et le tableau de bord sans collecte :

```bash
docker compose up -d db                    # PostgreSQL seul (le volume pgdata contient déjà les données)
python load_to_postgres.py                 # facultatif : recharge le CSV final (upsert, idempotent)
python -m streamlit run app/dashboard.py   # http://localhost:8501
```

Le nom du projet Compose est fixé (`name:` dans `docker-compose.yml`). Sans lui, Compose prend le nom du
dossier : après le renommage du dossier, le 15/12/2026, il a créé un volume `pgdata` vide, et les agrégats
OpenAQ, qui n'étaient chargés que par Spark, ont disparu du tableau de bord. Ils sont maintenant rechargés
depuis `data/openaq_*.csv` à chaque `docker compose up`, même sur une base neuve, sans relancer Spark ni Java.

## Architecture

```
 Open-Meteo Air Quality API (CAMS)          s3://openaq-data-archive (OpenAQ, anonyme)
            |                                            |
 collect_air_quality.py                      bigdata/openaq_download.py
            |                                            |
 data/air_quality.csv                        bigdata/raw/**/*.csv.gz
 data/cams_forecasts.csv                                 |
            |                                bigdata/spark_process.py (PySpark)
 load_to_postgres.py                           |-> bigdata/parquet/pays=../annee=../mois=..
            |                                  |
            v                                  v
 +------------------------- PostgreSQL 16 (Docker) -------------------------+
 | dim_ville  dim_polluant  dim_temps                                        |
 | fait_mesure (partitionnée par mois, index ville/date)                     |
 | mv_moyennes_journalieres (vue matérialisée)                               |
 | openaq_journalier  openaq_mensuel_pays (agrégats Spark)                   |
 +----------------------------------------------------------------------------+
            |  rôle aq_dashboard (lecture seule)
            v
 app/dashboard.py (Streamlit) : courbes, alertes OMS, prévision 24 h (forecast.py), OpenAQ
                                notebooks/prevision.ipynb : analyse et évaluation des modèles
```

| Fichier | Rôle |
|---|---|
| `config.py` | villes (nom et coordonnées), polluants, seuils OMS |
| `collect_air_quality.py` | collecte Open-Meteo (`--update` : seulement les nouvelles heures, et tout l'historique pour une ville ajoutée à `config.py`) et archive de la prévision CAMS |
| `sql/schema.sql`, `sql/roles.sql` | schéma en étoile, partitions, index, vue matérialisée ; droits du rôle en lecture seule |
| `load_to_postgres.py` | chargement idempotent du CSV (upsert), partitions mensuelles, rafraîchissement de la vue, rechargement des agrégats OpenAQ (`data/openaq_*.csv`) |
| `update_hourly.py` | tâche horaire : collecte `--update` puis chargement PostgreSQL (sauté si la base est injoignable) |
| `benchmark_index.py` | temps d'une requête avec et sans l'index ville/date |
| `app/dashboard.py` | tableau de bord Streamlit |
| `forecast.py`, `notebooks/prevision.ipynb` | modèles de prévision et analyse |
| `bigdata/openaq_download.py`, `bigdata/spark_process.py` | extrait OpenAQ, Parquet, agrégats |
| `bigdata/stations.csv`, `bigdata/stats_*.json` | stations OpenAQ retenues ; durées et volumes mesurés |
| `data/air_quality.csv`, `data/cams_forecasts.csv` | données collectées (jeu final, 11/09 au 21/12/2026) et prévisions CAMS archivées |
| `data/openaq_journalier.csv`, `data/openaq_mensuel_pays.csv` | agrégats OpenAQ produits par Spark |
| `docker-compose.yml`, `Dockerfile`, `.dockerignore` | base + chargement + application |
| `.env.example` | modèle du fichier `.env` (identifiants PostgreSQL), sans secret |
| `requirements.txt`, `requirements-dev.txt` | paquets Python (application ; notebook et big data en plus) |
| `docs/captures/` | captures du tableau de bord (section « Aperçu ») |

Non versionnés (`.gitignore`) : `.env` (mots de passe), `.venv/`, `__pycache__/`, `logs/` (compte rendu de
la tâche horaire), `bigdata/raw/`, `bigdata/parquet/` et `bigdata/probe_cache_*.csv` (re-téléchargeables ou
recalculables avec `bigdata/openaq_download.py` puis `bigdata/spark_process.py`).

## Prérequis par étape

| Logiciel | Étapes | Remarque |
|---|---|---|
| Python 3.11 | toutes | paquets dans `.venv` (`requirements.txt`, `requirements-dev.txt`) |
| Docker Desktop | 2, 3, 6, 7 | fournit PostgreSQL 16 ; un PostgreSQL local fonctionne aussi (adapter `.env`) |
| Java 8, 11 ou 17 | 5 | requis par PySpark 3.5 ; testé avec Temurin 8. Sous Windows, l'écriture Parquet a fonctionné sans `winutils.exe` |
| Accès Internet | 1, 4, 5 | Open-Meteo et S3 `openaq-data-archive` (anonyme) |

## Lancement étape par étape (sans Docker pour Python)

```bash
python -m venv .venv
.venv\Scripts\activate                     # Windows (Linux/macOS : source .venv/bin/activate)
pip install -r requirements-dev.txt        # requirements.txt suffit sans notebook ni big data

python collect_air_quality.py              # 1. collecte complète (92 jours, écrase le CSV) ; --update ensuite
docker compose up -d db                    #    PostgreSQL seul (ou un PostgreSQL local, voir .env)
python load_to_postgres.py                 # 2. chargement dans le schéma en étoile
python benchmark_index.py --villes-synthetiques 100   # temps avec / sans index
python -m streamlit run app/dashboard.py   # 3. tableau de bord (http://localhost:8501)
python -m notebook notebooks/prevision.ipynb   # 4. prévision
python bigdata/openaq_download.py          # 5. extrait OpenAQ (MA, ES, PT, FR ; sept.-nov. 2026)
python bigdata/spark_process.py            #    PySpark -> Parquet -> PostgreSQL
```

Ne pas relancer la collecte complète (étape 1 sans `--update`) sur le jeu final : elle écrase le CSV et
l'API ne remonte qu'à 92 jours, les premières semaines (depuis le 11/09/2026) seraient perdues.

**Mise à jour horaire (terminée)** : la tâche planifiée Windows « QualiteAir-update » a lancé `update_hourly.py`
toutes les heures (à HH:10) du 13/12/2026 au 21/12/2026 à 22:00, heure du PC (UTC). Dernier passage :
21/12 21:10 (code 0) ; la tâche n'a plus d'exécution prévue mais n'est pas supprimée. Le script lance `collect_air_quality.py --update`, puis
`load_to_postgres.py` : le tableau de bord voit les nouvelles heures sans relancer Docker (au plus 10 min
de cache). Si PostgreSQL est injoignable (Docker arrêté), seul le chargement est sauté, la tâche ne
signale pas d'échec et le passage suivant rattrape tout (upsert du CSV complet). Compte rendu de chaque
passage : `logs/update_hourly.log`. Création de la tâche (PowerShell, depuis le dossier du projet) :

```powershell
$d = (Get-Location).Path
Register-ScheduledTask -TaskName 'QualiteAir-update' `
  -Action (New-ScheduledTaskAction -Execute "$d\.venv\Scripts\python.exe" -Argument "`"$d\update_hourly.py`"" -WorkingDirectory $d) `
  -Trigger (New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Hours 1)) `
  -Settings (New-ScheduledTaskSettingsSet -StartWhenAvailable)
```

Bilan de la collecte horaire (`logs/update_hourly.log`) : 85 passages réussis et 3 échecs réseau (17/12
01:10, 18/12 12:08 et 20:11 : nom de domaine non résolu), rattrapés au passage suivant ; les heures où le PC
était éteint ou en veille ont été récupérées par `--update`. Docker Desktop était arrêté du 16/12 au 21/12 :
la base est restée au 16/12 00 h, puis a été rattrapée le 21/12 à 22:30 par `load_to_postgres.py`.

La forme `python -m ...` évite les lanceurs `.exe` du dossier `.venv\Scripts`, qu'une stratégie de contrôle
des applications Windows peut bloquer (c'est le cas de `jupyter.exe` sur le PC de développement, et d'une
DLL utilisée par `nbconvert` : le notebook a été réexécuté avec `nbclient`).
Sans base de données, le tableau de bord lit directement `data/air_quality.csv`.

## Résultats finaux (fin de la collecte, 21/12/2026)

| | Valeur |
|---|---|
| Période | 11/09/2026 00 h au 21/12/2026 21 h UTC (2 446 heures, 102 jours) |
| `data/air_quality.csv` | 9 784 lignes (4 villes × 2 446 h), 7 variables, aucune heure manquante |
| PostgreSQL `fait_mesure` | 68 488 lignes (partitions 2026_09 : 13 440 ; 10 : 20 832 ; 11 : 20 160 ; 12 : 14 056), chargées en 4,7 s |
| `mv_moyennes_journalieres` | 2 856 lignes |
| Prévisions CAMS archivées | 22 810 lignes, 107 émissions (12/12 23 h au 21/12 21 h ; 79 pour Tanger) |

**Prévision à 24 h** (réentraînement sur toutes les données, même code `forecast.py`, test sur les 14
derniers jours, du 7 au 21/12) : la régression linéaire réduit la MAE de 8 % par rapport à la valeur de la
veille (moyenne des 24 séries) ; la forêt aléatoire l'augmente de 6 %. Choix automatique du tableau de bord :
régression linéaire pour 22 séries sur 24, forêt aléatoire pour 2 (CO Casablanca, SO2 Marrakech).

**Comparaison avec la prévision CAMS** (section 4 du notebook, prévisions émises 24 à 48 h avant) :
189 heures communes du 13/12 23 h au 21/12 21 h UTC (119 pour Tanger, à partir du 16/12 23 h). MAE en µg/m³,
moyenne de PM2.5, NO2 et O3 :

| Ville | Valeur de la veille | Régression linéaire | Forêt aléatoire | Prévision CAMS |
|---|---|---|---|---|
| Casablanca | 11,19 | 9,93 | 10,74 | **3,56** |
| Rabat | 8,59 | 7,72 | 8,84 | **2,38** |
| Marrakech | 5,32 | 4,75 | 5,72 | **3,14** |
| Tanger | 5,14 | 4,74 | 6,87 | **1,25** |
| Moyenne des 12 séries | 7,56 | 6,78 | 8,04 | **2,58** |

CAMS a la plus petite MAE sur les 12 séries. Sur les 9 séries des 3 premières villes, comparables au premier
chiffrage (3,4 contre 7,1 sur 49 heures) : 3,0 contre 7,5 pour la régression linéaire. L'écart se confirme sur
8 jours : nos modèles, sans météo prévue, ne rattrapent pas CAMS.

## Résultats (détail et historique)

Mesures prises le 12-13/12/2026 sur un portable Intel Core i7-8665U (8 threads, 16 Go), Windows 11,
PostgreSQL 16 dans Docker Desktop.

**1. Collecte** : 2 233 heures par ville (11/09/2026 au 13/12/2026, UTC), 7 variables, aucune valeur
manquante. `--update` n'ajoute que les nouvelles heures et archive la prévision CAMS des 72 h suivantes.
Une heure où toutes les variables valent 0 (réponse invalide de l'API, observée le 14-15/12/2026) est traitée
comme manquante ; `--update` redemande les heures manquantes des 7 derniers jours. Dans l'onglet Courbes du
tableau de bord, une heure manquante coupe la courbe au lieu de l'afficher à 0.

**Ajout de Tanger (15/12/2026)** : il suffit d'ajouter la ville et ses coordonnées dans `config.py`
(Tanger : 35,7595 N ; 5,8340 O). Au `--update` suivant, toute ville absente du CSV reçoit son historique
complet depuis la première heure du CSV (paramètre `start_date` de l'API, au-delà de la limite de 92 jours
de `past_days`), puis suit la collecte horaire normale. Après l'ajout : 4 villes × 2 304 heures
(11/09/2026 00 h au 15/12/2026 23 h UTC), mêmes 7 variables, aucune valeur manquante. PM2.5 moyenne à
Tanger : 8,1 µg/m³, la plus faible des quatre villes (Casablanca 17,1). `load_to_postgres.py` ajoute la ville
à `dim_ville` depuis `config.py`.

**2. PostgreSQL**

- `fait_mesure` : 46 893 lignes (ville × polluant × heure) réparties en partitions mensuelles
  `fait_mesure_2026_09` ... `fait_mesure_2026_12` ; vue `mv_moyennes_journalieres` : 1 974 lignes.
  Avec Tanger (15/12/2026) : 64 512 lignes et 2 688 lignes, chargées en 5,4 s. Le banc d'essai ci-dessous
  date d'avant l'ajout (3 villes).
- Chargement complet : 3 à 5 s (upsert idempotent, relançable).
- Requête « moyenne journalière d'un polluant pour une ville sur une période »
  (`benchmark_index.py`, médiane de `EXPLAIN ANALYZE`) :

| Données | Période | Avec index | Sans index | Gain |
|---|---|---|---|---|
| 3 villes (46 872 lignes) | 1 semaine | 0,93 ms | 1,00 ms | 1,1× |
| | 30 jours | 2,98 ms | 4,65 ms | 1,6× |
| | 92 jours | 7,80 ms | 10,13 ms | 1,3× |
| + 100 villes fictives (1,6 M lignes) | 1 semaine | 0,42 ms | 16,6 ms | 40× |
| | 30 jours | 1,23 ms | 47,6 ms | 39× |
| | 92 jours | 3,53 ms | 106,6 ms | 30× |

  Avec 3 villes, le partitionnement par mois limite déjà la lecture et le filtre ville garde un tiers des
  lignes : l'index n'apporte presque rien. Il devient indispensable quand la plateforme couvre beaucoup de villes.

**3. Tableau de bord** : 4 onglets (courbes horaires ou journalières avec seuil OMS, alertes OMS par ville,
prévision 24 h, agrégats OpenAQ). L'onglet prévision montre l'observé des 72 dernières heures, **notre
prévision** (un seul modèle, avec en petit le modèle retenu et sa MAE ; choix automatique, voir 4) et, en
tirets, la **prévision CAMS** des mêmes 24 heures (lue en direct sur Open-Meteo ; hors ligne, dernière
prévision archivée). Les autres modèles (modèle non retenu, valeur de la veille) et la comparaison chiffrée
avec CAMS sont dans le notebook et ci-dessous (4).
Les villes du tableau de bord (filtres, titre, prévision) viennent de `config.py`, Tanger comprise.
Au 12/12/2026, avant l'ajout de Tanger, la PM2.5 journalière dépasse le seuil OMS de 15 µg/m³ dans
les trois villes (Casablanca 31,6 ; Rabat 21,6 ; Marrakech 25,7 µg/m³).

**4. Prévision à 24 h** (`notebooks/prevision.ipynb`, réexécuté le 21/12/2026 sur toutes les données :
4 villes × 6 polluants, test chronologique sur 14 jours) :

| MAE rapportée à la valeur de la veille (moyenne des 24 séries) | Fenêtre 23/11 au 7/12 | 14 derniers jours (7 au 21/12) |
|---|---|---|
| Valeur de la veille | 1,00 | 1,00 |
| Régression linéaire | 0,98 | **0,92** |
| Forêt aléatoire | 1,12 | 1,06 |

  La régression linéaire a la plus petite MAE sur 18 séries sur 24 (valeur de la veille : 5, forêt : 1).
  Exemple PM2.5 Casablanca, 14 derniers jours : MAE 10,2 / 11,1 / 11,9 µg/m³, RMSE 14,6 / 14,8 / 16,0 µg/m³
  (veille / linéaire / forêt). La fenêtre de test contient des épisodes de particules plus forts qu'à
  l'entraînement (PM2.5 moyenne à Casablanca : 16,1 µg/m³ à l'entraînement, 27,2 au test) : la forêt
  aléatoire ne prévoit pas au-delà de ce qu'elle a vu. Conclusion : sans météo prévue, la valeur de la veille
  reste une référence difficile à battre ; la régression linéaire ne l'améliore que de quelques pour cent.
  Résultats du 13/12 (3 villes, données jusqu'au 13/12) : 0,90 / 0,94 sur la fenêtre J-28 à J-14 et
  1,10 / 1,43 sur les 14 derniers jours (linéaire / forêt).

  **Choix automatique du modèle (tableau de bord)** : à chaque réentraînement (nouvelle heure de données),
  `forecast.select_and_forecast` entraîne la régression linéaire et la forêt aléatoire sans les 14 derniers
  jours, mesure leur MAE sur ces 14 jours (336 h non vues à l'entraînement), garde celle qui a la plus petite
  MAE, la réentraîne sur toute la série et n'affiche que sa prévision. La valeur de la veille sert de
  référence dans le notebook mais n'est pas candidate. Au 16/12/2026 (données jusqu'au 15/12 23 h, 4 villes
  × 6 polluants, Tanger comprise), la régression linéaire est retenue pour 21 séries sur 24 et la forêt
  aléatoire pour 3 (NO2 Casablanca, PM10 Marrakech, NO2 Tanger) ; environ 3 s par série. Exemple : PM2.5 Tanger, régression
  linéaire, MAE 2,8 µg/m³. Le choix peut changer d'un jour à l'autre, car la fenêtre de 14 jours avance avec
  les données. Au 21/12/2026 (données finales) : régression linéaire pour 22 séries sur 24, forêt aléatoire
  pour 2 (CO Casablanca, SO2 Marrakech), environ 2 s par série ; PM2.5 Tanger : régression linéaire, MAE 4,5 µg/m³.

  **Comparaison avec CAMS** : Open-Meteo n'archive pas les anciennes prévisions de qualité de l'air
  (variables `*_previous_day1` vides). Le projet archive donc lui-même la prévision CAMS à chaque collecte
  (`data/cams_forecasts.csv`). Avec une échéance de 1 h, l'erreur CAMS était exactement nulle (les
  « observations » sortent du même calcul CAMS) ; la comparaison retenue utilise des prévisions émises 24 à
  48 h avant (échéance effective : 26 h en médiane, 36 h au plus).

  Premier chiffrage, le 15/12/2026 (corrigé le 16/12, voir plus bas) : **49 heures communes** (13/12 23 h au
  15/12 23 h UTC) pour chacune des 9 séries (PM2.5, NO2, O3 × 3 villes ; Tanger, ajoutée le 15/12, n'a pas
  encore d'heure commune). Moyenne des 9 séries, en µg/m³ :

| | MAE | RMSE |
|---|---|---|
| Valeur de la veille | 7,14 | 9,08 |
| Régression linéaire | 7,10 | 9,44 |
| Forêt aléatoire | 7,30 | 9,52 |
| Prévision CAMS | **3,42** | **4,96** |

  CAMS a la plus petite MAE sur 8 séries sur 9 (exception : O3 à Marrakech, où la valeur de la veille fait
  à peine mieux). Nos modèles ne font pas mieux que la valeur de la veille sur cette période. **L'échantillon
  est encore très petit** : 2 jours seulement, pendant un épisode de particules, avec seulement 29 émissions
  CAMS valides archivées sur 73 heures (PC éteint ou en veille, et 10 émissions invalides retirées). Rappel :
  les « observations » sont l'analyse CAMS. Ce score mesure donc la capacité à anticiper le calcul CAMS
  suivant, pas la qualité de l'air mesurée au sol, ce qui avantage CAMS. La collecte continue ; il faut 1 à
  2 semaines avant de conclure.

  **Chiffrage final (21/12/2026)** : 189 heures communes (8 jours) et 4 villes ; voir « Résultats finaux ».
  MAE moyenne 2,6 µg/m³ pour CAMS contre 6,8 pour la régression linéaire, CAMS meilleur sur les 12 séries.

  **Correction du 16/12/2026** : le premier chiffrage publié (régression linéaire meilleure que CAMS, MAE
  moyenne 19,8 contre 22,6) était faux. Entre le 14/12 12 h et le 15/12 13 h UTC, l'API a renvoyé par moments
  des réponses où toutes les variables valaient 0, enregistrées comme des mesures (26 h × 3 villes dans
  `air_quality.csv`, 10 émissions dans `cams_forecasts.csv`). `collect_air_quality.py` traite maintenant une
  heure entièrement à 0 comme manquante, et `--update` redemande les heures manquantes des 7 derniers jours ;
  les 78 heures ont été récupérées avec leurs vraies valeurs.

**5. Big data OpenAQ** (`bigdata/stats_download.json`, `bigdata/stats_spark.json`)

| Étape | Volume | Durée |
|---|---|---|
| Liste de l'archive | 56 851 stations | |
| Découverte (8 000 stations sondées, ordre aléatoire fixe) | 2 218 actives en oct. 2026 | 87 s |
| Téléchargement sept.-nov. 2026, 54 stations (ES 25, FR 25, PT 4, MA 0) | 4 427 fichiers, 3,0 Mo gzip | 108 s |
| Spark : lecture + nettoyage | 431 759 lignes brutes | 89 s |
| Spark : écriture Parquet partitionné `pays/annee/mois` (9 partitions) | 405 697 lignes, 2,9 Mo | 46 s |
| Spark : agrégats relus depuis le Parquet | 14 188 lignes journalières, 45 mensuelles | 16 s |
| Chargement PostgreSQL | | 1 s |
| **Total Spark** | | **155 s** |

  Les agrégats sont aussi écrits dans `data/openaq_journalier.csv` (1,7 Mo) et `data/openaq_mensuel_pays.csv`,
  que `load_to_postgres.py` recharge à chaque exécution. Relance du 16/12/2026 (fichiers déjà téléchargés,
  `openaq_download.py --reuse-stations` : 15 s) : mêmes volumes (405 697 lignes Parquet, 14 188 et 45 lignes
  d'agrégats), Spark en 137 s.

  Le temps est dominé par l'ouverture de milliers de petits fichiers (problème classique des « petits
  fichiers ») ; une fois en Parquet, les agrégats prennent 16 s. Aucune station marocaine active n'a été
  trouvée : sur les 2 218 stations actives de l'échantillon, 92 seulement sont en Afrique (4 %), contre 671
  aux États-Unis.

## Sécurité

- **Secrets** : mots de passe dans `.env`, exclu par `.gitignore` et `.dockerignore` ; modèle sans secret
  dans `.env.example`. Aucun mot de passe dans le code.
- **Moindre privilège** : le tableau de bord se connecte avec le rôle `aq_dashboard` : `SELECT` seulement,
  `default_transaction_read_only = on`, droits retirés à `PUBLIC` sur le schéma. Dans Docker Compose,
  le conteneur `app` ne reçoit que les identifiants de ce rôle, pas ceux de l'administrateur.
- PostgreSQL et Streamlit n'écoutent que sur `127.0.0.1` ; l'image applicative tourne sans root.

## Licences, limites et biais

**Sources et licences**
- Données de qualité de l'air : **CAMS** (Copernicus Atmosphere Monitoring Service), produites par le
  CEPMMT (ECMWF) pour l'Union européenne dans le cadre du programme Copernicus. Mention requise :
  « Generated using Copernicus Atmosphere Monitoring Service information [2026] ». Ni la Commission
  européenne ni le CEPMMT ne sont responsables de l'usage qui en est fait.
- Accès via l'**API Open-Meteo Air Quality** (https://open-meteo.com), données sous licence
  **CC BY 4.0** : attribution à Open-Meteo obligatoire ; usage gratuit non commercial.
- **OpenAQ** (https://openaq.org) : archive ouverte sur AWS (Registry of Open Data). OpenAQ agrège des
  fournisseurs dont les licences varient (souvent CC BY 4.0) ; la licence de chaque fournisseur s'applique.
- Seuils : lignes directrices OMS 2021 sur la qualité de l'air.

**Limites du modèle de données**
- Les valeurs sont des **sorties de modèle** (CAMS global, maille d'environ 40 km au Maroc), pas des mesures
  de stations. Une maille couvre une ville entière et ses environs : les pics locaux (trafic, industrie,
  quartiers) sont lissés et la pollution réellement respirée peut être bien plus forte.
- Casablanca et Rabat sont proches à cette résolution ; les écarts entre villes sont en partie un effet de grille.
- Les poussières désertiques (épisodes sahariens) dominent souvent PM10/PM2.5 au Maroc ; CAMS les représente
  mais avec une incertitude forte sur l'intensité et le calendrier.
- Les dernières heures sont des prévisions courtes, révisées ensuite ; elles ne sont pas remplacées par `--update`.
- Les modèles de prévision apprennent à reproduire CAMS, pas la réalité au sol ; leur évaluation mesure leur
  capacité à anticiper CAMS. Chiffrage final face à la prévision CAMS (189 heures communes, 13 au 21/12/2026) :
  CAMS fait nettement mieux que nos modèles (MAE moyenne 2,6 contre 6,8 µg/m³ pour la régression linéaire).

**Limites de la comparaison avec CAMS et de la collecte**
- 8 jours de comparaison seulement (5 pour Tanger), en décembre : le résultat ne vaut pas pour d'autres saisons.
- La collecte dépendait du PC allumé : 107 émissions CAMS archivées sur 215 heures possibles. Les mesures
  manquées ont été récupérées après coup, mais pas les prévisions CAMS de ces heures-là.
- Dans cette comparaison, nos modèles sont entraînés jusqu'à la première émission archivée (12/12 23 h,
  15/12 pour Tanger) et ne sont pas réentraînés pendant les 8 jours, alors que CAMS est recalculé en continu.
- Collecte arrêtée le 21/12/2026 : le tableau de bord montre des données figées à cette date (sauf nouvelle
  collecte avec `--update`).

**Biais**
- **Couverture** : quatre grandes villes seulement ; les zones rurales, les petites villes et les quartiers
  défavorisés proches des sources (zones industrielles, axes routiers) ne sont pas représentés.
- **OpenAQ** : les stations sont très inégalement réparties. Dans l'échantillon examiné, 4 % des stations
  actives sont en Afrique et aucune au Maroc : le projet ne peut pas confronter CAMS à des mesures au sol
  marocaines avec cette source. Une moyenne « par pays » reflète l'emplacement des stations (souvent
  urbaines) plus que l'exposition de la population, et dépend des stations tirées (25 au plus par pays,
  4 seulement au Portugal). Le pays est déduit des coordonnées (ville GeoNames la plus proche), avec des
  erreurs possibles près des frontières. Capteurs à bas coût (mesure à la minute, ex. Portugal) et stations
  de référence (horaires) sont mélangés : le nombre de mesures n'est pas comparable entre pays.
- **Temporel** : 102 jours (11/09 au 21/12/2026, automne et début d'hiver) ne couvrent pas la saisonnalité
  annuelle ; les modèles ne sont pas valables pour d'autres saisons sans réentraînement.
- **Usage** : les alertes sont indicatives et ne remplacent pas les communications officielles (Direction
  Générale de la Météorologie, ministère de la Transition énergétique). Les seuils OMS sont plus stricts que les
  normes marocaines : « au-dessus du seuil OMS » ne signifie pas « illégal ».
