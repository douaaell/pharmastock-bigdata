"""Score la dernière journée avec le modèle retenu, à partir de gold.stock_features_courant (réconciliation
batch + speed faite par le job 05). Publie dans Gold et dans Postgres (couche de service)."""
import _chemin  # noqa: F401
import json
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pharmastock import lake, config, ml
from pharmastock.spark_session import get_spark

if __name__ == "__main__":
    spark = get_spark("07-score")
    meta = json.load(open(f"{config.LAKE}/_status/metrics.json"))
    j = lake.lire(spark, "gold", "stock_features_courant")   # déjà réconcilié batch + speed (job 05)
    dmax = j.agg(F.max("date")).first()[0]
    modele = PipelineModel.load(f"{config.LAKE}/models/rupture_best")
    p = (modele.transform(ml.preparer(j)).withColumn("probabilite", vector_to_array("probability")[1])
         .withColumn("rupture_7j_predite", (F.col("probabilite") >= meta["seuil"]).cast("int"))
         .withColumn("date_calcul", F.lit(str(dmax))).withColumn("modele", F.lit(meta["modele"])))
    prod = lake.lire(spark, "silver", "produits").select("produit_id", F.col("nom").alias("produit"))
    pharma = lake.lire(spark, "silver", "pharmacies").select("pharmacie_id", F.col("nom").alias("pharmacie"), "ville")
    sortie = (p.join(prod, "produit_id").join(pharma, "pharmacie_id")
              .select("date_calcul", "pharmacie_id", "pharmacie", "ville", "produit_id", "produit", "categorie",
                      "critique", "stock_fin", "couverture", "commande_en_cours", "probabilite",
                      "rupture_7j_predite", "modele"))
    lake.ecrire(sortie, "gold", "predictions_rupture")
    lake.vers_postgres(sortie, "predictions_rupture")
    print("à risque :", sortie.where("rupture_7j_predite = 1").count(), "sur", sortie.count())
