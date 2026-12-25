"""Chemin SPEED : températures des frigos.
 - Bronze : tous les messages bruts
 - Silver : mesures valides (GX) ; hors bornes (-5 à 30 °C) = panne capteur -> quarantaine
 - Alertes : fenêtre glissante par frigo (event time, watermark 2 min). Alerte si, sur toute la
   fenêtre, la température reste au-dessus de 8 °C ou en dessous de 2 °C."""
import _chemin  # noqa: F401
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from pharmastock import lake, quality, config
from pharmastock.metrics import EcouteurPostgres
from pharmastock.spark_session import get_spark

SCHEMA = StructType([StructField("frigo_id", IntegerType()), StructField("pharmacie_id", IntegerType()),
                     StructField("ts", StringType()), StructField("temperature", DoubleType())])


def mesures(batch, batch_id):
    if batch.isEmpty():
        return
    b = (batch.select(F.from_json("valeur", SCHEMA).alias("m")).select("m.*")
         .withColumn("ts", F.to_timestamp("ts")).cache())
    # contrôle de bornes en dur pour séparer les lignes ; GX sur le lot complet pour le rapport
    ok_gx, detail = quality.valider("temperatures", b)
    bon = b.where(F.col("frigo_id").isNotNull() & F.col("temperature").between(-5, 30))
    mauvais = b.subtract(bon)
    if not ok_gx:
        lake.ecrire(mauvais, "quarantaine", "temperatures", "append")
    lake.ecrire(bon, "silver", "temperatures", "append")
    lake.vers_postgres(bon.select("frigo_id", "pharmacie_id", "ts", "temperature"), "mesures_recentes", "append")
    b.unpersist()


def alertes(agg, batch_id):
    a = (agg.where((F.col("nb") >= 3) & ((F.col("tmin") > config.TEMP_MAX) | (F.col("tmax") < config.TEMP_MIN)))
         .select("frigo_id", F.col("fenetre.start").alias("fenetre_debut"),
                 F.col("fenetre.end").alias("fenetre_fin"), "tmin", "tmax", "tmoy", "nb",
                 F.when(F.col("tmin") > 12, "critique").otherwise("warning").alias("gravite")))
    if a.isEmpty():
        return
    lake.ecrire(a, "gold", "incidents_froid", "append")
    lake.vers_postgres(a, "alertes_froid", "append")   # la vue alertes_froid_v dédoublonne


if __name__ == "__main__":
    spark = get_spark("03-stream-temp", kafka=True)
    spark.streams.addListener(EcouteurPostgres())
    flux = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", config.KAFKA)
            .option("subscribe", config.TOPIC_TEMP).option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false").load()
            .select(F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
                    "partition", "offset", "timestamp"))
    # 1) Bronze brut
    (flux.withColumn("_ingested_at", F.current_timestamp())
     .withColumn("_source", F.lit("capteurs-frigos")).writeStream.format(config.FMT)
     .option("path", config.chemin("bronze", "temperatures"))
     .option("checkpointLocation", f"{config.LAKE}/_checkpoints/temp_bronze")
     .queryName("temp_bronze").trigger(processingTime="10 seconds").start())
    # 2) Silver + Postgres
    (flux.writeStream.foreachBatch(mesures).queryName("temp_silver")
     .option("checkpointLocation", f"{config.LAKE}/_checkpoints/temp_silver")
     .trigger(processingTime="10 seconds").start())
    # 3) Alertes par fenêtre
    m = (flux.select(F.from_json("valeur", SCHEMA).alias("m")).select("m.*")
         .withColumn("ts", F.to_timestamp("ts")).where(F.col("temperature").between(-5, 30)))
    agg = (m.withWatermark("ts", "2 minutes")
           .groupBy(F.window("ts", config.FENETRE_ALERTE, "1 minute").alias("fenetre"), "frigo_id")
           .agg(F.min("temperature").alias("tmin"), F.max("temperature").alias("tmax"),
                F.avg("temperature").alias("tmoy"), F.count("*").alias("nb")))
    (agg.writeStream.outputMode("update").foreachBatch(alertes).queryName("temp_alertes")
     .option("checkpointLocation", f"{config.LAKE}/_checkpoints/temp_alertes")
     .trigger(processingTime="10 seconds").start())
    spark.streams.awaitAnyTermination()
