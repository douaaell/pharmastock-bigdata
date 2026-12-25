"""Lance toute la chaîne batch en local : données, tests, Bronze, Silver, Gold, modèle, scoring, KMeans.

    pip install -r requirements.txt
    python executer_local.py              # jeu réduit (60 produits, 400 jours), environ 5 minutes
    python executer_local.py --complet    # jeu complet (300 produits, 730 jours)

Spark tourne en mode local avec des fichiers Parquet : pas besoin de Docker pour cette partie.
Les résultats sont dans lake/ (voir lake/_status/metrics.json)."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import urllib.request

RACINE = os.path.dirname(os.path.abspath(__file__))
JOBS = ["01_ingest_bronze_batch", "04_bronze_to_silver", "05_silver_to_gold",
        "06_train_model", "07_score_and_export", "09_segmentation_kmeans"]
WINUTILS = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/"


def verifier_environnement():
    manque = []
    for module in ["pyspark", "great_expectations", "pandas", "numpy", "matplotlib"]:
        try:
            __import__(module)
        except ImportError:
            manque.append(module)
    if manque:
        sys.exit("Il manque : " + ", ".join(manque) + "\nLancez d'abord : pip install -r requirements.txt")
    if shutil.which("java") is None:
        sys.exit("Java est introuvable. Installez Java 17 ou 21 puis ouvrez un nouveau terminal.")


def installer_winutils():
    """Sous Windows, Spark ne peut pas écrire de fichiers sans winutils.exe et hadoop.dll."""
    if os.name != "nt":
        return
    dossier = os.path.join(os.getenv("HADOOP_HOME") or "C:\\hadoop", "bin")
    os.makedirs(dossier, exist_ok=True)
    for nom in ["winutils.exe", "hadoop.dll"]:
        cible = os.path.join(dossier, nom)
        if not os.path.exists(cible):
            print(f"Téléchargement de {nom} vers {dossier}")
            urllib.request.urlretrieve(WINUTILS + nom, cible)


def lancer(args, titre):
    print(f"\n=== {titre}", flush=True)
    r = subprocess.run([sys.executable] + args, cwd=RACINE)
    if r.returncode != 0:
        sys.exit(f"\nÉchec à l'étape : {titre}. Voir le message ci-dessus.")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--complet", action="store_true", help="300 produits sur 730 jours")
    a.add_argument("--sans-tests", action="store_true")
    a.add_argument("--garder", action="store_true", help="ne pas effacer lake/ avant de commencer")
    a = a.parse_args()

    verifier_environnement()
    installer_winutils()
    if not a.garder:
        shutil.rmtree(os.path.join(RACINE, "lake"), ignore_errors=True)

    produits, jours = ("300", "730") if a.complet else ("60", "400")
    lancer(["data/generate_data.py", "--produits", produits, "--jours", jours, "--out", "data/out"],
           f"Génération des données ({produits} produits, {jours} jours)")
    if not a.sans_tests:
        lancer(["-m", "pytest", "-q", "tests"], "Tests unitaires")
    for job in JOBS:
        lancer([f"jobs/{job}.py"], job)

    chemin = os.path.join(RACINE, "lake", "_status", "metrics.json")
    m = json.load(open(chemin))
    print("\n=== Terminé")
    print(f"modèle retenu : {m['modele']}, seuil {m['seuil']}")
    print(f"AUC test {m['auc_test']:.3f}, rappel {m['rappel']:.3f}, précision {m['precision']:.3f}")
    print("fichiers : lake/_status/metrics.json, lake/_status/courbe_pr.png, lake/gold/")


if __name__ == "__main__":
    main()
