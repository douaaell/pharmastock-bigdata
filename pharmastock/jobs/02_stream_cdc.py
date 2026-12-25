"""Chemin SPEED : lit les topics Debezium (ventes, stock, commandes) en micro-batch de 10 s.
Pour chaque lot : (1) Bronze brut, (2) décodage + dernier événement par clé, (3) validation Great
Expectations, (4) MERGE dans Silver (upsert, suppression si op = d) ou quarantaine.
Le checkpoint mémorise les offsets Kafka : après une panne, on reprend où on s'était arrêté.
Bronze est at-least-once (un lot rejoué est ré-écrit) ; Silver est idempotent grâce au MERGE."""
import _chemin  # noqa: F401
from pyspark.sql import functions as F
from pharmastock import lake, transform, quality, config
from pharmastock.metrics import EcouteurPostgres
from pharmastock.spark_session import get_spark


def traiter(nom):
    def fn(df, batch_id):
        if df.isEmpty():
            return
        df = df.cache()
        lake.ecrire(df.withColumn("_ingested_at", F.current_timestamp())
                      .withColumn("_source", F.lit("debezium-mysql")), "bronze", f"{nom}_cdc", "append")
        etat = transform.typer(transform.decoder_cdc(df, nom), nom)
        ok, detail = quality.valider(f"{nom}_live", etat)
        if ok:
            lake.merge_cdc(df.sparkSession, etat, "silver", f"{nom}_live", transform.CLES[nom])
        else:
            print(f"[{nom}] lot {batch_id} non conforme -> quarantaine", detail)
            lake.ecrire(etat, "quarantaine", f"{nom}_live", "append")
        df.unpersist()
    return fn


if __name__ == "__main__":
    spark = get_spark("02-stream-cdc", kafka=True)
    spark.streams.addListener(EcouteurPostgres())
    for nom, topic in config.TOPICS.items():
        flux = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", config.KAFKA).option("subscribe", topic)
                .option("startingOffsets", "earliest").option("failOnDataLoss", "false").load()
                .select(F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
                        "partition", "offset", "timestamp"))
        (flux.writeStream.foreachBatch(traiter(nom)).queryName(f"cdc_{nom}")
         .option("checkpointLocation", f"{config.LAKE}/_checkpoints/cdc_{nom}")
         .trigger(processingTime="10 seconds").start())
    spark.streams.awaitAnyTermination()
