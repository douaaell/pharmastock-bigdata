"""Silver -> Gold : features ML (avec l'étiquette), cube des ventes, et export du cube vers Postgres
(couche de service pour Superset). C'est ici que les deux chemins Lambda sont réconciliés."""
import _chemin  # noqa: F401
from pyspark.sql import functions as F
from pharmastock import lake, transform, vues, config
from pharmastock.spark_session import get_spark

if __name__ == "__main__":
    spark = get_spark("05-silver-gold")
    ventes = vues.lire_ventes(spark)
    prod = lake.lire(spark, "silver", "produits")
    feats = transform.construire_features(
        lake.lire(spark, "silver", "stock_hist"), ventes, prod,
        lake.lire(spark, "silver", "fournisseurs"), lake.lire(spark, "silver", "calendrier"))
    lake.ecrire(feats, "gold", "stock_features")
    print("features:", feats.count())
    # réconciliation des deux chemins Lambda dans Gold : dernier jour batch + stock/commandes du CDC
    dmax = feats.agg(F.max("date")).first()[0]
    live = lake.lire(spark, "silver", "stock_live") if lake.existe(spark, "silver", "stock_live") else None
    cmd = lake.lire(spark, "silver", "commandes_live") if lake.existe(spark, "silver", "commandes_live") else None
    courant = transform.reconcilier(feats.where(F.col("date") == F.lit(dmax)), live, cmd)
    lake.ecrire(courant, "gold", "stock_features_courant")
    print("stock_features_courant:", courant.count(), "lignes, speed pris en compte :", live is not None)
    cube = transform.cube_ventes(ventes, prod)
    lake.ecrire(cube, "gold", "cube_ventes")
    lake.vers_postgres(cube, "cube_ventes")
    # exemple de requête analytique Spark SQL sur le cube (rollup par pharmacie)
    cube.createOrReplaceTempView("cube")
    spark.sql("""SELECT pharmacie_id, SUM(quantite) AS quantite FROM cube
                 WHERE niveau = 'pTT' GROUP BY pharmacie_id ORDER BY quantite DESC""").show(5)
