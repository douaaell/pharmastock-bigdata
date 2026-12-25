"""Tests de la logique CDC, de la réconciliation et des features.
Lancer : python -m pytest -q tests

Les petits DataFrames sont construits en SQL (VALUES) et non avec createDataFrame :
sous Windows, createDataFrame lance un worker Python qui plante avec PySpark 4."""
import datetime
import json
import os
import sys

import pytest
from pyspark.sql import SparkSession

from pharmastock import transform


def sql_litteral(v):
    if v is None:
        return "NULL"
    if isinstance(v, datetime.date):
        return f"DATE'{v.isoformat()}'"
    if isinstance(v, str):
        return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return repr(v)


def creer(spark, lignes, schema):
    """creer(spark, [(1, 'a')], 'id int, nom string')"""
    cols = [c.strip().split(" ", 1) for c in schema.split(",")]
    selects = [
        "SELECT " + ", ".join(f"CAST({sql_litteral(v)} AS {t}) AS {n}" for (n, t), v in zip(cols, ligne))
        for ligne in lignes
    ]
    return spark.sql(" UNION ALL ".join(selects))


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pharmastock.spark_session import _preparer_windows
    _preparer_windows()
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def evt(op, avant, apres, ts):
    return json.dumps({"before": avant, "after": apres, "op": op, "ts_ms": ts})


def bronze(spark, lignes):
    return creer(spark, [(f'{{"commande_id":{k}}}', v, 0, i) for i, (k, v) in enumerate(lignes)],
                 "cle string, valeur string, partition int, offset long")


def ligne(i, statut):
    return {"commande_id": i, "pharmacie_id": 1, "produit_id": 5, "quantite": 10,
            "statut": statut, "date_prevue": 20000}


def test_dernier_evenement_par_cle(spark):
    b = bronze(spark, [(1, evt("c", None, ligne(1, "CREEE"), 1)),
                       (1, evt("u", ligne(1, "CREEE"), ligne(1, "ENVOYEE"), 2)),
                       (2, evt("c", None, ligne(2, "CREEE"), 3))])
    r = {x["commande_id"]: x["statut"] for x in transform.decoder_cdc(b, "commandes").collect()}
    assert r == {1: "ENVOYEE", 2: "CREEE"}


def test_delete_garde_la_cle_avec_op_d(spark):
    b = bronze(spark, [(1, evt("c", None, ligne(1, "CREEE"), 1)),
                       (1, evt("d", ligne(1, "ANNULEE"), None, 2)),
                       (1, None)])                         # tombstone : ignoré
    r = transform.decoder_cdc(b, "commandes").collect()
    assert len(r) == 1 and r[0]["op"] == "d" and r[0]["commande_id"] == 1


def test_rejeu_idempotent(spark):
    b = bronze(spark, [(1, evt("c", None, ligne(1, "CREEE"), 1))])
    assert transform.decoder_cdc(b.union(b), "commandes").count() == 1   # même message reçu deux fois


def test_typer_dates_debezium(spark):
    df = creer(spark, [(1, 20000, 1700000000000)], "pharmacie_id int, date_vente int, maj_le long")
    r = transform.typer(df, "ventes").first()
    assert str(r["date_vente"]) == "2024-10-04" and r["maj_le"].year == 2023


def test_features_etiquette_rupture(spark):
    # le stock tombe à 0 au jour 6 : les jours 0 à 5 voient une rupture dans les 7 jours suivants
    d0 = datetime.date(2026, 1, 1)
    stock = [10, 8, 6, 4, 2, 1, 0, 0, 3, 5, 6, 7, 8, 9]
    sh = creer(spark, [(1, 1, d0 + datetime.timedelta(days=i), s, 0) for i, s in enumerate(stock)],
               "pharmacie_id int, produit_id int, date date, stock_fin int, commande_en_cours int")
    ve = creer(spark, [(1, 1, d0, 2)], "pharmacie_id int, produit_id int, date_vente date, quantite int")
    pr = creer(spark, [(1, "x", "antibiotique", 0, 1, 1)],
               "produit_id int, nom string, categorie string, froid int, critique int, fournisseur_id int")
    fo = creer(spark, [(1, "g", 3, 10.0)], "fournisseur_id int, nom string, delai_jours int, prix double")
    ca = creer(spark, [(d0 + datetime.timedelta(days=i), 0, 0) for i in range(14)],
               "date date, ferie int, grippe int")
    f = transform.construire_features(sh, ve, pr, fo, ca).orderBy("date").collect()
    assert f[0]["rupture_7j"] == 1          # le stock atteint 0 dans les 7 jours suivants
    assert f[8]["rupture_7j"] is None       # pas assez de futur pour l'étiquette


def test_reconciliation_speed_remplace_le_batch(spark):
    batch = creer(spark, [(1, 1, datetime.date(2026, 12, 15), 10, 5.0, 0),
                          (1, 2, datetime.date(2026, 12, 15), 20, 5.0, 0)],
                  "pharmacie_id int, produit_id int, date date, stock_fin int, v7 double, commande_en_cours int")
    live = creer(spark, [(1, 1, 2)], "pharmacie_id int, produit_id int, quantite int")
    cmd = creer(spark, [(1, 2, "EN_TRANSIT"), (1, 1, "RECUE")],
                "pharmacie_id int, produit_id int, statut string")
    r = {x["produit_id"]: x for x in transform.reconcilier(batch, live, cmd).collect()}
    assert r[1]["stock_fin"] == 2 and abs(r[1]["couverture"] - 0.4) < 1e-9   # stock venu du CDC
    assert r[2]["stock_fin"] == 20                                           # pas de stock live : batch gardé
    assert r[2]["commande_en_cours"] == 1 and r[1]["commande_en_cours"] == 0
