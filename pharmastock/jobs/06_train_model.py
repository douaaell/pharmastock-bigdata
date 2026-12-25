"""Entraîne RandomForest et GBT pour prédire rupture_7j, choisit le meilleur sur la validation,
règle le seuil de décision sur la validation (rappel d'abord, une rupture ratée coûte plus cher
qu'une fausse alerte), évalue sur le test et trace le tout dans MLflow."""
import _chemin  # noqa: F401
import json, os, datetime as dt
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pharmastock import lake, config, ml
from pharmastock.spark_session import get_spark


def prep_stages():
    return [
        Imputer(inputCols=ml.NUM, outputCols=[c + "_i" for c in ml.NUM], strategy="median"),
        StringIndexer(inputCol="categorie", outputCol="cat_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["cat_idx"], outputCols=["cat_vec"], handleInvalid="keep"),
        VectorAssembler(inputCols=[c + "_i" for c in ml.NUM] + ml.BIN + ["cat_vec"], outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=False, withStd=True),
    ]


def matrice(pred, seuil):
    p = pred.withColumn("y", (F.col("proba") >= seuil).cast("int"))
    r = p.groupBy("rupture_7j", "y").count().collect()
    m = {(x["rupture_7j"], x["y"]): x["count"] for x in r}
    tp, fp, fn, tn = m.get((1, 1), 0), m.get((0, 1), 0), m.get((1, 0), 0), m.get((0, 0), 0)
    prec = tp / (tp + fp) if tp + fp else 0.0
    rap = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rap / (prec + rap) if prec + rap else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": prec, "rappel": rap, "f1": f1}


def choisir_seuil(pred_val, rappel_cible=0.85):
    """Balaie les seuils sur la validation. Retourne (seuil retenu, courbe précision-rappel).
    Seuil retenu : le plus grand qui garde un rappel >= cible ; sinon celui qui maximise F2."""
    courbe, meilleur, repli = [], None, (0.5, -1)
    for sc in [i / 100 for i in range(5, 96, 5)]:
        m = matrice(pred_val, sc)
        f2 = (5 * m["precision"] * m["rappel"] / (4 * m["precision"] + m["rappel"])
              if (4 * m["precision"] + m["rappel"]) else 0)
        courbe.append({"seuil": sc, "precision": m["precision"], "rappel": m["rappel"], "f1": m["f1"]})
        if m["rappel"] >= rappel_cible:
            meilleur = sc
        if f2 > repli[1]:
            repli = (sc, f2)
    return (meilleur if meilleur is not None else repli[0]), courbe


def tracer_courbe(courbe, seuil, chemin_png):
    """Courbe précision-rappel (validation) avec le seuil retenu ; ignorée si matplotlib est absent."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return None
    plt.figure(figsize=(5, 4))
    plt.plot([c["rappel"] for c in courbe], [c["precision"] for c in courbe], marker="o", ms=3)
    r = next(c for c in courbe if abs(c["seuil"] - seuil) < 1e-9)
    plt.scatter([r["rappel"]], [r["precision"]], color="red", zorder=3, label=f"seuil retenu = {seuil}")
    plt.xlabel("rappel"); plt.ylabel("précision"); plt.title("Courbe précision-rappel (validation)")
    plt.grid(alpha=.3); plt.legend(); plt.tight_layout(); plt.savefig(chemin_png, dpi=120); plt.close()
    return chemin_png


if __name__ == "__main__":
    spark = get_spark("06-train", postgres=False)
    f = ml.preparer(lake.lire(spark, "gold", "stock_features").where("rupture_7j IS NOT NULL")
                    .withColumn("rupture_7j", F.col("rupture_7j").cast("double")))
    dmax = f.agg(F.max("date")).first()[0]
    d_test = dmax - dt.timedelta(days=90)
    d_val = d_test - dt.timedelta(days=60)
    purge = dt.timedelta(days=7)   # l'étiquette regarde 7 jours devant : on évite le chevauchement
    train = f.where(F.col("date") < F.lit(d_val - purge))
    val = f.where((F.col("date") >= F.lit(d_val)) & (F.col("date") < F.lit(d_test - purge)))
    test = f.where(F.col("date") >= F.lit(d_test))
    pos = train.where("rupture_7j = 1").count()
    neg = train.where("rupture_7j = 0").count()
    ratio = neg / max(pos, 1)
    train = train.withColumn("poids", F.when(F.col("rupture_7j") == 1, F.lit(ratio)).otherwise(F.lit(1.0))).cache()
    print(f"train={pos + neg} (positifs {pos}, {100 * pos / (pos + neg):.1f}%) poids positif={ratio:.1f}")

    candidats = {
        "random_forest": RandomForestClassifier(labelCol="rupture_7j", featuresCol="features",
                                                weightCol="poids", numTrees=60, maxDepth=8, seed=42),
        "gbt": GBTClassifier(labelCol="rupture_7j", featuresCol="features", weightCol="poids",
                             maxIter=40, maxDepth=5, seed=42),
    }
    ev_roc = BinaryClassificationEvaluator(labelCol="rupture_7j", metricName="areaUnderROC")
    ev_pr = BinaryClassificationEvaluator(labelCol="rupture_7j", metricName="areaUnderPR")
    modeles, scores = {}, {}
    for nom, algo in candidats.items():
        # fit sur le train uniquement : imputation, échelle et modèle apprennent sur le passé
        m = Pipeline(stages=prep_stages() + [algo]).fit(train)
        pv = m.transform(val)
        scores[nom] = {"auc_val": ev_roc.evaluate(pv), "auc_pr_val": ev_pr.evaluate(pv)}
        modeles[nom] = m
        print(nom, scores[nom])
    meilleur = max(scores, key=lambda k: scores[k]["auc_val"])
    modele = modeles[meilleur]

    def avec_proba(df):
        return modele.transform(df).withColumn("proba", vector_to_array("probability")[1])

    seuil, courbe = choisir_seuil(avec_proba(val))
    pt = avec_proba(test).cache()
    res = {"modele": meilleur, "seuil": seuil, "auc_test": ev_roc.evaluate(pt),
           "auc_pr_test": ev_pr.evaluate(pt), "date_test_debut": str(d_test),
           "taux_positifs_train": pos / (pos + neg), "candidats": scores}
    res.update({k: v for k, v in matrice(pt, seuil).items()})
    print(json.dumps(res, indent=1))

    modele.write().overwrite().save(f"{config.LAKE}/models/rupture_best")
    os.makedirs(f"{config.LAKE}/_status", exist_ok=True)
    png = tracer_courbe(courbe, seuil, f"{config.LAKE}/_status/courbe_pr.png")
    with open(f"{config.LAKE}/_status/courbe_pr.json", "w") as fh:
        json.dump(courbe, fh, indent=1)
    res["courbe_pr"] = courbe
    res["date_entrainement"] = dt.datetime.now().isoformat(timespec="seconds")
    os.makedirs(f"{config.LAKE}/_status", exist_ok=True)
    try:
        import mlflow, mlflow.spark
        mlflow.set_tracking_uri(config.MLFLOW_URI)
        mlflow.set_experiment("pharmastock-rupture")
        with mlflow.start_run(run_name=meilleur) as run:
            mlflow.log_params({"modele": meilleur, "seuil": seuil, "date_test_debut": str(d_test)})
            mlflow.log_metrics({k: v for k, v in res.items()
                                if isinstance(v, (int, float)) and k != "seuil"})
            for nom, s in scores.items():
                mlflow.log_metrics({f"{nom}_{k}": v for k, v in s.items()})
            if res["auc_test"] >= config.AUC_MIN:
                mlflow.spark.log_model(modele, "modele", registered_model_name="pharmastock_rupture")
            mlflow.log_artifact(f"{config.LAKE}/_status/courbe_pr.json")
            if png:
                mlflow.log_artifact(png)
            res["mlflow_run"] = run.info.run_id
    except Exception as e:  # MLflow indisponible : le résultat reste écrit dans le lake
        print("suivi MLflow ignoré (normal en local) :", type(e).__name__)
    with open(f"{config.LAKE}/_status/metrics.json", "w") as fh:
        json.dump(res, fh, indent=1)
