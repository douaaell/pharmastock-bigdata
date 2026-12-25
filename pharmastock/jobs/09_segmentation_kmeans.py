"""Segmente les produits avec KMeans (k = 3) à partir de leur comportement : rotation, variabilité,
taux de rupture, couverture moyenne. Segments : critique (le plus de ruptures), rotation_rapide, rotation_lente."""
import _chemin  # noqa: F401
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import functions as F
from pharmastock import lake, config
from pharmastock.spark_session import get_spark

COLS = ["rotation", "variabilite", "taux_rupture", "couverture_moy"]

if __name__ == "__main__":
    spark = get_spark("09-kmeans")
    f = lake.lire(spark, "gold", "stock_features")
    prod = (f.groupBy("produit_id")
            .agg(F.avg("qte").alias("rotation"), F.stddev("qte").alias("sd"),
                 F.avg((F.col("stock_fin") == 0).cast("double")).alias("taux_rupture"),
                 F.avg(F.least(F.col("couverture"), F.lit(60.0))).alias("couverture_moy"))
            .withColumn("variabilite", F.col("sd") / F.greatest(F.col("rotation"), F.lit(0.1)))
            .fillna(0.0, subset=COLS).cache())
    pipe = Pipeline(stages=[VectorAssembler(inputCols=COLS, outputCol="raw"),
                            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
                            KMeans(k=3, seed=42, featuresCol="features", predictionCol="cluster")])
    m = pipe.fit(prod)
    p = m.transform(prod)
    silhouette = ClusteringEvaluator(featuresCol="features", predictionCol="cluster").evaluate(p)
    # nom des segments d'après le comportement moyen de chaque cluster
    moy = {r["cluster"]: r for r in p.groupBy("cluster").agg(F.avg("rotation").alias("rotation"),
           F.avg("taux_rupture").alias("taux_rupture"), F.count("*").alias("n")).collect()}
    critique = max(moy, key=lambda c: moy[c]["taux_rupture"])
    reste = sorted([c for c in moy if c != critique], key=lambda c: moy[c]["rotation"])
    noms = {critique: "critique", reste[0]: "rotation_lente", reste[1]: "rotation_rapide"}
    # nom du segment par expression Spark (pas de createDataFrame Python : évite le worker Python sous Windows)
    segment = (F.when(F.col("cluster") == critique, F.lit("critique"))
               .when(F.col("cluster") == reste[0], F.lit("rotation_lente"))
               .otherwise(F.lit("rotation_rapide")))
    out = (p.withColumn("segment", segment)
           .join(lake.lire(spark, "silver", "produits")
                 .select("produit_id", F.col("nom").alias("produit"), "categorie", "critique"), "produit_id")
           .select("produit_id", "produit", "categorie", "critique", "segment", "rotation", "variabilite",
                   "taux_rupture", "couverture_moy"))
    lake.ecrire(out, "gold", "segments_produits")
    lake.vers_postgres(out, "segments_produits")
    print("silhouette =", round(silhouette, 3))
    out.groupBy("segment").agg(F.count("*").alias("produits"), F.round(F.avg("rotation"), 2).alias("rotation"),
                               F.round(F.avg("taux_rupture"), 3).alias("taux_rupture")).show()
    try:
        import mlflow
        mlflow.set_tracking_uri(config.MLFLOW_URI)
        mlflow.set_experiment("pharmastock-segmentation")
        with mlflow.start_run(run_name="kmeans_k3"):
            mlflow.log_params({"k": 3, "features": ",".join(COLS)})
            mlflow.log_metric("silhouette", silhouette)
    except Exception as e:
        print("suivi MLflow ignoré (normal en local) :", type(e).__name__)
