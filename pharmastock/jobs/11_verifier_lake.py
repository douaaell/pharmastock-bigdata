"""Vérifie le contenu du lakehouse (couches bronze, silver, gold) et affiche le nombre de lignes."""
import _chemin  # noqa: F401
import os
from pharmastock import config, lake
from pharmastock.spark_session import get_spark

COUCHES = ["bronze", "silver", "gold", "quarantaine"]

if __name__ == "__main__":
    spark = get_spark("11-verifier-lake", postgres=False)
    for couche in COUCHES:
        dossier = os.path.join(config.LAKE, couche)
        if not os.path.isdir(dossier):
            continue
        tables = sorted(
            d for d in os.listdir(dossier)
            if os.path.isdir(os.path.join(dossier, d)) and not d.startswith("_")
        )
        print(f"=== {couche.upper()} ===")
        for nom in tables:
            if lake.existe(spark, couche, nom):
                nb = lake.lire(spark, couche, nom).count()
                print(f"  {couche}.{nom}: {nb} lignes")
