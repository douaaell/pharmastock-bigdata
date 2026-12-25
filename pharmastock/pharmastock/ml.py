"""Colonnes et préparation communes à l'entraînement et au scoring."""
from pyspark.sql import functions as F

NUM = ["stock_fin", "v7", "v30", "sd30", "couverture", "tendance", "delai_jours", "ferie_7j"]
BIN = ["commande_en_cours", "ferie", "grippe", "froid", "critique"]


def preparer(df):
    for c in NUM + BIN:
        df = df.withColumn(c, F.col(c).cast("double"))
    return df
