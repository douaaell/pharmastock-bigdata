"""Durées de conservation (voir governance/catalogue.yml) : ventes 24 mois, températures 90 jours.
Supprime les lignes trop anciennes dans Bronze et Silver, puis VACUUM les fichiers retirés.
Appelé en fin de DAG. Le VACUUM suit la rétention Delta par défaut (7 jours) : le time travel
reste donc possible sur cette durée."""
import _chemin  # noqa: F401
from pharmastock import config, lake
from pharmastock.spark_session import get_spark

# (couche, table, condition de suppression)
REGLES = [
    ("silver", "ventes_hist", "date_vente < add_months(current_date(), -24)"),
    ("silver", "ventes_live", "date_vente < add_months(current_date(), -24)"),
    ("bronze", "ventes_cdc", "_ingested_at < add_months(current_timestamp(), -24)"),
    ("bronze", "temperatures", "_ingested_at < current_timestamp() - INTERVAL 90 DAYS"),
    ("silver", "temperatures", "ts < current_timestamp() - INTERVAL 90 DAYS"),
]

if __name__ == "__main__":
    spark = get_spark("10-retention")
    total = 0
    for couche, nom, cond in REGLES:
        if not lake.existe(spark, couche, nom):
            continue
        p = config.chemin(couche, nom)
        n = int(spark.sql(f"DELETE FROM delta.`{p}` WHERE {cond}").collect()[0][0] or 0)
        spark.sql(f"VACUUM delta.`{p}`")
        total += n
        print(f"{couche}.{nom}: {n} lignes hors durée de conservation supprimées")
    try:
        import psycopg2
        with psycopg2.connect(host=config.PG_HOTE, dbname=config.PG_BASE, user=config.PG_USER,
                              password=config.PG_MDP) as c:
            c.cursor().execute("INSERT INTO audit_rgpd(action, cible, nb_lignes, vacuum) VALUES (%s,%s,%s,%s)",
                               ("retention", "bronze+silver", total, True))
    except Exception as e:
        print("audit non écrit :", e)
