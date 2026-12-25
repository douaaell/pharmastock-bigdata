"""DAG nocturne PharmaStock (chemin batch de l'architecture Lambda).
dépôt fournisseurs -> Bronze -> Silver (GX) -> Gold -> entraînement -> évaluation -> scoring.
Le chemin speed (CDC et capteurs) tourne en continu dans les conteneurs stream-cdc et stream-temp."""
import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.python import PythonSensor

LAKE = os.getenv("LAKE_PATH", "/lake")
AUC_MIN = float(os.getenv("AUC_MIN", "0.75"))
JOBS = "/opt/pharmastock/jobs"
JOUR = "{{ data_interval_end | ds }}"

args = {"owner": "pharmastock", "retries": 1, "retry_delay": timedelta(minutes=2)}


def lire(nom):
    with open(f"{LAKE}/_status/{nom}.json") as f:
        return json.load(f)


def choisir_gx():
    return "bronze_vers_gold" if lire("gx_batch")["valide"] else "quarantaine_alerte"


def choisir_modele():
    return "scorer_et_publier" if lire("metrics")["auc_test"] >= AUC_MIN else "garder_ancien_modele"


def fichier_present(jour):
    """Vrai quand le fournisseur a déposé son fichier du jour (le marqueur .done est écrit en dernier)."""
    return os.path.exists(f"{LAKE}/depot/fournisseurs_{jour}.done")


def quarantaine():
    raise AirflowFailException("Great Expectations a rejeté un lot : voir /lake/_status/gx_batch.json "
                               "et le dossier /lake/quarantaine. Arrêt contrôlé, Gold inchangé.")


with DAG("pharmastock_nightly", description="Batch nocturne PharmaStock", default_args=args,
         start_date=datetime(2026, 12, 1), schedule="0 2 * * *", catchup=False,
         tags=["pharmastock", "lambda"]) as dag:

    attendre_fichier = PythonSensor(task_id="attendre_fournisseurs", python_callable=fichier_present,
                                    op_kwargs={"jour": JOUR}, poke_interval=60, timeout=2 * 3600,
                                    mode="reschedule")
    bronze = BashOperator(task_id="ingestion_bronze", bash_command=f"python {JOBS}/01_ingest_bronze_batch.py {JOUR}")
    silver = BashOperator(task_id="validation_gx_silver", bash_command=f"python {JOBS}/04_bronze_to_silver.py")
    branche_gx = BranchPythonOperator(task_id="lot_valide", python_callable=choisir_gx)
    alerte = PythonOperator(task_id="quarantaine_alerte", python_callable=quarantaine)
    gold = BashOperator(task_id="bronze_vers_gold", bash_command=f"python {JOBS}/05_silver_to_gold.py")
    entrainer = BashOperator(task_id="entrainement_mllib", bash_command=f"python {JOBS}/06_train_model.py")
    branche_auc = BranchPythonOperator(task_id="auc_suffisante", python_callable=choisir_modele)
    segmenter = BashOperator(task_id="segmentation_kmeans", bash_command=f"python {JOBS}/09_segmentation_kmeans.py")
    catalogue = BashOperator(task_id="maj_catalogue",
                             bash_command="python /opt/pharmastock/governance/load_catalogue.py")
    retention = BashOperator(task_id="retention_rgpd", bash_command=f"python {JOBS}/10_retention.py")
    ancien = EmptyOperator(task_id="garder_ancien_modele")
    scorer = BashOperator(task_id="scorer_et_publier", bash_command=f"python {JOBS}/07_score_and_export.py")
    fin = EmptyOperator(task_id="fin", trigger_rule="none_failed_min_one_success")

    attendre_fichier >> bronze >> silver >> branche_gx >> [gold, alerte]
    gold >> entrainer >> branche_auc >> [scorer, ancien]
    gold >> segmenter
    [scorer, ancien, segmenter] >> fin >> [catalogue, retention]