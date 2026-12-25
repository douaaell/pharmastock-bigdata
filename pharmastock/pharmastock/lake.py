"""Lecture / écriture du lakehouse. En production le format est Delta ; en test local, Parquet."""
from pyspark.sql import functions as F
from . import config


def ecrire(df, couche, nom, mode="overwrite"):
    df.write.format(config.FMT).mode(mode).save(config.chemin(couche, nom))


def lire(spark, couche, nom):
    return spark.read.format(config.FMT).load(config.chemin(couche, nom))


def existe(spark, couche, nom):
    p = config.chemin(couche, nom)
    if config.FMT == "delta":
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(spark, p)
    import os
    return os.path.exists(p)


def merge_cdc(spark, etat, couche, nom, cles):
    """Applique un lot d'événements CDC (un seul événement par clé, colonne op) :
    upsert si op != 'd', suppression si op = 'd'. Idempotent : rejouer le lot ne change rien."""
    chemin = config.chemin(couche, nom)
    vivants = etat.where(F.col("op") != "d").drop("op", "offset", "ts_ms")
    if not existe(spark, couche, nom):
        vivants.write.format(config.FMT).mode("overwrite").save(chemin)
        return
    if config.FMT != "delta":
        raise RuntimeError("merge_cdc demande Delta")
    from delta.tables import DeltaTable
    cible = DeltaTable.forPath(spark, chemin)
    cond = " AND ".join(f"c.{k} = n.{k}" for k in cles)
    (cible.alias("c").merge(etat.drop("offset", "ts_ms").alias("n"), cond)
     .whenMatchedDelete(condition="n.op = 'd'")
     .whenMatchedUpdate(condition="n.op != 'd'",
                        set={c: f"n.{c}" for c in vivants.columns})
     .whenNotMatchedInsert(condition="n.op != 'd'",
                           values={c: f"n.{c}" for c in vivants.columns})
     .execute())


def vers_postgres(df, table, mode="overwrite"):
    if not config.USE_PG:   # lancement local sans Postgres
        return
    w = df.write.option("truncate", "true")   # garde la table (et ses droits) à chaque recharge
    w.jdbc(config.PG_URL, table, mode, properties=config.PG_PROPS)
