"""Bronze -> Silver pour les données batch. Chaque jeu passe par Great Expectations ;
s'il est non conforme il part en quarantaine et n'entre pas dans Silver.
Écrit /lake/_status/gx_batch.json (lu par le DAG Airflow)."""
import _chemin  # noqa: F401
import json, os
from pyspark.sql import functions as F
from pharmastock import lake, quality, config
from pharmastock.spark_session import get_spark

INT, DBL = "int", "double"


def typer(df, nom):
    if nom == "ventes_hist":
        return (df.select(F.col("vente_id").cast("long"), F.to_date("date_vente").alias("date_vente"),
                          F.col("pharmacie_id").cast(INT), F.col("produit_id").cast(INT),
                          F.col("quantite").cast(INT), F.col("patient_hash").alias("patient_id")))
    if nom == "stock_hist":
        return df.select(F.col("pharmacie_id").cast(INT), F.col("produit_id").cast(INT),
                         F.to_date("date").alias("date"), F.col("stock_fin").cast(INT),
                         F.col("commande_en_cours").cast(INT))
    if nom == "fournisseurs":
        return df.select(F.col("fournisseur_id").cast(INT), "nom",
                         F.col("delai_jours").cast(INT), F.col("prix").cast(DBL))
    if nom == "produits":
        return df.select(F.col("produit_id").cast(INT), "nom", "categorie", F.col("froid").cast(INT),
                         F.col("critique").cast(INT), F.col("fournisseur_id").cast(INT))
    if nom == "pharmacies":
        return df.select(F.col("pharmacie_id").cast(INT), "nom", "ville")
    if nom == "calendrier":
        return df.select(F.to_date("date").alias("date"), F.col("ferie").cast(INT), F.col("grippe").cast(INT))


# (table Bronze, table Silver, règle GX ou None)
JEUX = [("ventes_historique", "ventes_hist", "ventes"), ("stock_historique", "stock_hist", "stock_hist"),
        ("fournisseurs", "fournisseurs", "fournisseurs"), ("produits", "produits", None),
        ("pharmacies", "pharmacies", None), ("calendrier", "calendrier", None)]

if __name__ == "__main__":
    spark = get_spark("04-bronze-silver", postgres=False)
    tout_valide, rapport = True, {}
    for bronze, silver, regle in JEUX:
        df = typer(lake.lire(spark, "bronze", bronze), silver)
        ok, detail = (True, []) if regle is None else quality.valider(regle, df)
        rapport[silver] = {"valide": bool(ok), "regles": [[t, bool(s), n] for t, s, n in detail]}
        if ok:
            lake.ecrire(df, "silver", silver)
        else:
            tout_valide = False
            lake.ecrire(df, "quarantaine", silver, "append")
        print(silver, "OK" if ok else "QUARANTAINE", detail)
    os.makedirs(f"{config.LAKE}/_status", exist_ok=True)
    with open(f"{config.LAKE}/_status/gx_batch.json", "w") as f:
        json.dump({"valide": tout_valide, "detail": rapport}, f, indent=1)
