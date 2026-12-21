"""Temps d'une requête ville/période sur fait_mesure, avec puis sans l'index idx_mesure_ville_date.

Usage : python benchmark_index.py [--repeat 50] [--villes-synthetiques 100]

L'index est supprimé dans une transaction annulée ensuite (ROLLBACK) : la base n'est pas modifiée.
Le temps retenu est la médiane du « Execution Time » de EXPLAIN ANALYZE (côté serveur).

Avec 3 villes, le filtre sur la ville garde un tiers des lignes et l'index apporte peu. L'option
--villes-synthetiques N ajoute, dans la même transaction annulée, N villes fictives (copies bruitées
de la ville étudiée) pour mesurer l'effet de l'index sur une plateforme couvrant beaucoup de villes.
"""

import argparse
import statistics
from datetime import timedelta

from db import connect

QUERY = """
SELECT date_trunc('day', m.horodatage) AS jour, AVG(m.valeur)
FROM fait_mesure m
WHERE m.ville_id = (SELECT ville_id FROM dim_ville WHERE nom = %(ville)s)
  AND m.polluant_id = (SELECT polluant_id FROM dim_polluant WHERE code = %(polluant)s)
  AND m.horodatage >= %(debut)s AND m.horodatage < %(fin)s
GROUP BY 1 ORDER BY 1
"""

CASES = {
    "1 semaine": 7,
    "30 jours": 30,
    "92 jours": 92,
}


def plan_nodes(plan):
    """Types de nœuds d'accès aux tables utilisés par le plan (Seq Scan, Index Scan...)."""
    nodes = set()
    if "Relation Name" in plan and plan["Relation Name"].startswith("fait_mesure"):
        nodes.add(plan["Node Type"])
    for child in plan.get("Plans", []):
        nodes |= plan_nodes(child)
    return nodes


def measure(cur, params, repeat):
    times, nodes = [], set()
    for _ in range(repeat):
        cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + QUERY, params)
        result = cur.fetchone()[0][0]
        times.append(result["Execution Time"])
        nodes |= plan_nodes(result["Plan"])
    return statistics.median(times), nodes


def add_synthetic_cities(cur, n, source_city):
    cur.execute("""INSERT INTO dim_ville (nom, pays, latitude, longitude)
                   SELECT 'Synthetique_' || g, 'Test', 0, 0 FROM generate_series(1, %s) g""", (n,))
    cur.execute("""
        INSERT INTO fait_mesure (temps_id, ville_id, polluant_id, horodatage, valeur)
        SELECT m.temps_id, v.ville_id, m.polluant_id, m.horodatage, m.valeur * (0.8 + random() * 0.4)
        FROM fait_mesure m
        JOIN dim_ville src ON src.ville_id = m.ville_id AND src.nom = %s
        CROSS JOIN dim_ville v
        WHERE v.nom LIKE 'Synthetique\\_%%'
    """, (source_city,))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repeat", type=int, default=50)
    parser.add_argument("--ville", default="Casablanca")
    parser.add_argument("--polluant", default="pm2_5")
    parser.add_argument("--villes-synthetiques", type=int, default=0)
    args = parser.parse_args()

    conn = connect("admin")
    cur = conn.cursor()
    if args.villes_synthetiques:
        add_synthetic_cities(cur, args.villes_synthetiques, args.ville)  # annulé par le rollback final
    cur.execute("ANALYZE fait_mesure")
    cur.execute("SELECT MAX(horodatage), COUNT(*) FROM fait_mesure")
    last, total = cur.fetchone()
    print(f"fait_mesure : {total} lignes ; requête : {args.ville} / {args.polluant} ; médiane sur {args.repeat} exécutions\n")

    results = {}
    for label, days in CASES.items():
        params = {"ville": args.ville, "polluant": args.polluant,
                  "debut": last - timedelta(days=days), "fin": last}
        results[label] = {"avec": measure(cur, params, args.repeat)}

    cur.execute("DROP INDEX idx_mesure_ville_date")  # annulé par le rollback ci-dessous
    for label, days in CASES.items():
        params = {"ville": args.ville, "polluant": args.polluant,
                  "debut": last - timedelta(days=days), "fin": last}
        results[label]["sans"] = measure(cur, params, args.repeat)
    conn.rollback()

    print(f"{'Période':<10} {'avec index (ms)':>16} {'sans index (ms)':>16} {'gain':>6}   plans")
    for label, r in results.items():
        (t_with, n_with), (t_without, n_without) = r["avec"], r["sans"]
        print(f"{label:<10} {t_with:>16.3f} {t_without:>16.3f} {t_without / t_with:>5.1f}x"
              f"   {'/'.join(sorted(n_with))} vs {'/'.join(sorted(n_without))}")
    conn.close()


if __name__ == "__main__":
    main()
