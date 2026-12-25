"""Fusion des deux chemins Lambda : l'historique batch (Silver *_hist) et les événements
temps réel (Silver *_live, alimentés par le CDC)."""
from pyspark.sql import functions as F
from . import lake

COLS_V = ["vente_id", "date_vente", "pharmacie_id", "produit_id", "quantite", "patient_id"]


def lire_ventes(spark):
    hist = lake.lire(spark, "silver", "ventes_hist").select(*COLS_V).withColumn("_p", F.lit(0))
    if not lake.existe(spark, "silver", "ventes_live"):
        return hist.drop("_p")
    live = lake.lire(spark, "silver", "ventes_live").select(*COLS_V).withColumn("_p", F.lit(1))
    u = hist.unionByName(live)
    # même vente_id des deux côtés : on garde la version issue du CDC (plus récente)
    from pyspark.sql import Window
    w = Window.partitionBy("vente_id").orderBy(F.desc("_p"))
    return u.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r", "_p")
