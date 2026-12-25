"""Droit à l'effacement : supprime un patient (identifiant brut ou hash) dans Bronze et Silver,
journalise l'opération. Avec --vacuum, supprime aussi physiquement les anciens fichiers
(sinon le time travel permet encore de relire l'ancienne version).
Usage : python jobs/08_rgpd_effacement.py --patient P00042 [--vacuum]"""
import _chemin  # noqa: F401
import argparse, hashlib
from pharmastock import config, lake
from pharmastock.spark_session import get_spark

if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--patient", required=True)
    a.add_argument("--vacuum", action="store_true")
    a = a.parse_args()
    h = a.patient if len(a.patient) == 64 else hashlib.sha256((config.SEL + a.patient).encode()).hexdigest()
    spark = get_spark("08-rgpd")
    total = 0
    cibles = [("silver", "ventes_hist", "patient_id"), ("silver", "ventes_live", "patient_id"),
              ("bronze", "ventes_historique", "patient_hash"), ("bronze", "ventes_cdc", "valeur")]
    for couche, nom, col in cibles:
        if not lake.existe(spark, couche, nom):
            continue
        p = config.chemin(couche, nom)
        cond = f"{col} LIKE '%{h}%'" if col == "valeur" else f"{col} = '{h}'"
        n = spark.sql(f"DELETE FROM delta.`{p}` WHERE {cond}").collect()[0][0]
        total += int(n or 0)
        print(f"{couche}.{nom}: {n} lignes supprimées")
        if a.vacuum:
            spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            spark.sql(f"VACUUM delta.`{p}` RETAIN 0 HOURS")   # démo ; en prod garder 168 h par défaut
    try:
        import psycopg2
        with psycopg2.connect(host=config.PG_HOTE, dbname=config.PG_BASE, user=config.PG_USER,
                              password=config.PG_MDP) as c:
            c.cursor().execute("INSERT INTO audit_rgpd(action, cible, nb_lignes, vacuum) VALUES (%s,%s,%s,%s)",
                               ("effacement", h[:12] + "...", total, a.vacuum))
    except Exception as e:
        print("audit non écrit :", e)
