"""Chemin BATCH : charge les fichiers (historique + dépôt fournisseurs) en Bronze, bruts, en texte,
avec la date d'ingestion et le fichier source."""
import _chemin  # noqa: F401
import os, sys
from pyspark.sql import functions as F
from pharmastock import config, lake
from pharmastock.spark_session import get_spark

DATA = config.DATA_DIR
DEPOT = config.DEPOT_DIR
FICHIERS = ["pharmacies", "produits", "calendrier", "ventes_historique", "stock_historique"]

if __name__ == "__main__":
    jour = sys.argv[1] if len(sys.argv) > 1 else None
    spark = get_spark("01-bronze-batch", postgres=False)
    for nom in FICHIERS:
        df = spark.read.option("header", True).csv(f"{DATA}/{nom}.csv")
        df = df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_source", F.input_file_name())
        lake.ecrire(df, "bronze", nom)
        print(nom, df.count())
    # fichier fournisseurs du jour si présent, sinon celui du jeu de données
    f = f"{DEPOT}/fournisseurs_{jour}.csv" if jour and os.path.exists(f"{DEPOT}/fournisseurs_{jour}.csv") \
        else f"{DATA}/fournisseurs.csv"
    df = (spark.read.option("header", True).csv(f)
          .withColumn("_ingested_at", F.current_timestamp()).withColumn("_source", F.lit(f)))
    lake.ecrire(df, "bronze", "fournisseurs")
    print("fournisseurs depuis", f)
