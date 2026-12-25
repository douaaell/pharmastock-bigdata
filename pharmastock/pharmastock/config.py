"""Configuration commune. Les valeurs par défaut conviennent au lancement local ;
docker-compose les remplace par des variables d'environnement."""
import os

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__))).replace("\\", "/")

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
LAKE = os.getenv("LAKE_PATH", f"{RACINE}/lake")
FMT = os.getenv("LAKE_FORMAT", "parquet")            # "delta" dans Docker
DATA_DIR = os.getenv("DATA_DIR", f"{RACINE}/data/out")
DEPOT_DIR = os.getenv("DEPOT_DIR", f"{LAKE}/depot")
SEL = os.getenv("PSEUDO_SALT", "changeme")
FENETRE_ALERTE = os.getenv("ALERT_WINDOW", "10 minutes")
AUC_MIN = float(os.getenv("AUC_MIN", "0.75"))
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")

PG_HOTE = os.getenv("PG_HOST", "postgres")
PG_BASE = os.getenv("PG_DB", "serving")
PG_USER = os.getenv("PG_USER", "pharma")
PG_MDP = os.getenv("PG_PASSWORD", "pharma")
PG_URL = f"jdbc:postgresql://{PG_HOTE}:5432/{PG_BASE}"
PG_PROPS = {"user": PG_USER, "password": PG_MDP, "driver": "org.postgresql.Driver"}
# Postgres n'est utilisé que si PG_HOST est défini (donc dans Docker)
USE_PG = os.getenv("USE_PG", "1" if os.getenv("PG_HOST") else "0") == "1"

TOPICS = {
    "ventes": "pharma.pharma.ventes",
    "stock": "pharma.pharma.stock",
    "commandes": "pharma.pharma.commandes_fournisseurs",
}
TOPIC_TEMP = "temperatures"
TEMP_MIN, TEMP_MAX = 2.0, 8.0   # plage de conservation des produits froids


def chemin(couche, nom):
    return f"{LAKE}/{couche}/{nom}"
