"""Logique métier commune aux chemins batch et speed (c'est ce qui limite le risque Lambda :
un seul code de transformation, appelé par les deux)."""
from pyspark.sql import functions as F, Window
from pyspark.sql.types import (StructType, StructField, LongType, IntegerType,
                               StringType, DoubleType)

CHAMPS = {
    "ventes": [("vente_id", LongType()), ("date_vente", IntegerType()),
               ("pharmacie_id", IntegerType()), ("produit_id", IntegerType()),
               ("quantite", IntegerType()), ("patient_id", StringType())],
    "stock": [("pharmacie_id", IntegerType()), ("produit_id", IntegerType()),
              ("quantite", IntegerType()), ("seuil", IntegerType()), ("maj_le", LongType())],
    "commandes": [("commande_id", LongType()), ("pharmacie_id", IntegerType()),
                  ("produit_id", IntegerType()), ("quantite", IntegerType()),
                  ("statut", StringType()), ("date_prevue", IntegerType())],
}
CLES = {"ventes": ["vente_id"], "stock": ["pharmacie_id", "produit_id"],
        "commandes": ["commande_id"]}


def _struct(champs):
    return StructType([StructField(n, t) for n, t in champs])


def decoder_cdc(bronze, nom):
    """Bronze (cle, valeur, partition, offset...) -> dernier événement de chaque clé.
    Les tombstones (valeur nulle) sont ignorés ; pour un delete on garde la ligne 'before'."""
    ligne = _struct(CHAMPS[nom])
    schema = StructType([StructField("before", ligne), StructField("after", ligne),
                         StructField("op", StringType()), StructField("ts_ms", LongType())])
    ev = (bronze.where(F.col("valeur").isNotNull())
          .withColumn("e", F.from_json("valeur", schema))
          .select("partition", "offset", F.col("e.op").alias("op"), F.col("e.ts_ms").alias("ts_ms"),
                  F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after")).alias("l"))
          .select("partition", "offset", "op", "ts_ms", "l.*"))
    w = Window.partitionBy(*CLES[nom]).orderBy(F.desc("ts_ms"), F.desc("offset"))
    return (ev.withColumn("_r", F.row_number().over(w)).where("_r = 1")
            .drop("_r", "partition"))


def typer(df, nom):
    """Debezium envoie DATE en jours depuis 1970 et DATETIME en millisecondes."""
    if "date_vente" in df.columns:
        df = df.withColumn("date_vente", F.expr("date_add(to_date('1970-01-01'), date_vente)"))
    if "date_prevue" in df.columns:
        df = df.withColumn("date_prevue", F.expr("date_add(to_date('1970-01-01'), date_prevue)"))
    if "maj_le" in df.columns:
        df = df.withColumn("maj_le", (F.col("maj_le") / 1000).cast("timestamp"))
    return df


def pseudonymiser(df, colonne, sel):
    """Hash salé SHA-256 : on ne garde jamais l'identifiant patient en clair."""
    return df.withColumn(colonne, F.sha2(F.concat(F.lit(sel), F.col(colonne).cast("string")), 256))


def construire_features(stock_hist, ventes, produits, fournisseurs, calendrier):
    """Une ligne par (pharmacie, produit, jour) avec les features et l'étiquette rupture_7j.
    stock_hist : pharmacie_id, produit_id, date, stock_fin, commande_en_cours
    ventes     : pharmacie_id, produit_id, date_vente, quantite
    """
    vj = (ventes.groupBy("pharmacie_id", "produit_id", "date_vente")
          .agg(F.sum("quantite").alias("qte")).withColumnRenamed("date_vente", "date"))
    base = (stock_hist.join(vj, ["pharmacie_id", "produit_id", "date"], "left")
            .fillna({"qte": 0})
            .join(calendrier, "date", "left").fillna({"ferie": 0, "grippe": 0}))
    w = Window.partitionBy("pharmacie_id", "produit_id").orderBy("date")
    w7, w30, wf = w.rowsBetween(-6, 0), w.rowsBetween(-29, 0), w.rowsBetween(1, 7)
    f = (base
         .withColumn("v7", F.avg("qte").over(w7))
         .withColumn("v30", F.avg("qte").over(w30))
         .withColumn("sd30", F.stddev("qte").over(w30))
         .withColumn("ferie_7j", F.sum("ferie").over(wf))
         .withColumn("stock_min_futur", F.min("stock_fin").over(wf))
         .withColumn("n_futur", F.count(F.lit(1)).over(wf)))
    f = (f.withColumn("couverture", F.col("stock_fin") / F.greatest(F.col("v7"), F.lit(0.1)))
         .withColumn("tendance", F.col("v7") / F.greatest(F.col("v30"), F.lit(0.1)))
         .withColumn("rupture_7j",
                     F.when(F.col("n_futur") == 7, (F.col("stock_min_futur") <= 0).cast("int"))))
    f = (f.join(produits.select("produit_id", "categorie", "froid", "critique", "fournisseur_id"),
                "produit_id")
         .join(fournisseurs.select("fournisseur_id", "delai_jours"), "fournisseur_id"))
    return f.select("pharmacie_id", "produit_id", "date", "stock_fin", "qte", "v7", "v30", "sd30",
                    "couverture", "tendance", "commande_en_cours", "ferie", "ferie_7j", "grippe",
                    "categorie", "froid", "critique", "delai_jours", "rupture_7j")


def cube_ventes(ventes, produits):
    v = (ventes.join(produits.select("produit_id", "categorie"), "produit_id")
         .withColumn("semaine", F.date_format(F.date_trunc("week", "date_vente"), "yyyy-MM-dd")))
    return (v.cube("pharmacie_id", "categorie", "semaine")
            .agg(F.sum("quantite").alias("quantite"), F.count(F.lit(1)).alias("nb_lignes"))
            .withColumn("niveau", F.concat_ws("", F.when(F.col("pharmacie_id").isNull(), F.lit("T")).otherwise(F.lit("p")),
                                                  F.when(F.col("categorie").isNull(), F.lit("T")).otherwise(F.lit("c")),
                                                  F.when(F.col("semaine").isNull(), F.lit("T")).otherwise(F.lit("s")))))


def reconcilier(batch_dernier_jour, stock_live=None, commandes_live=None):
    """Réconciliation Lambda : on part des features du dernier jour de l'historique (chemin batch) et on
    remplace le stock et les commandes en cours par ceux du chemin speed (CDC) quand ils existent."""
    j = batch_dernier_jour
    if stock_live is not None:
        live = stock_live.select("pharmacie_id", "produit_id", F.col("quantite").alias("stock_live"))
        j = (j.join(live, ["pharmacie_id", "produit_id"], "left")
             .withColumn("stock_fin", F.coalesce(F.col("stock_live").cast("int"), F.col("stock_fin")))
             .drop("stock_live")
             .withColumn("couverture", F.col("stock_fin") / F.greatest(F.col("v7"), F.lit(0.1))))
    if commandes_live is not None:
        ouv = (commandes_live.where(F.col("statut").isin("CREEE", "ENVOYEE", "EN_TRANSIT"))
               .select("pharmacie_id", "produit_id").distinct().withColumn("_o", F.lit(1)))
        j = (j.join(ouv, ["pharmacie_id", "produit_id"], "left")
             .withColumn("commande_en_cours", F.coalesce(F.col("_o"), F.col("commande_en_cours")))
             .drop("_o"))
    return j
