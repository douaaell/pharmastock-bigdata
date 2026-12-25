"""Charge le catalogue (catalogue.yml) dans Postgres pour le rendre interrogeable depuis Grafana ou Superset :
tables catalogue_tables et catalogue_lignage. Lancé par le DAG après chaque passage.
Usage : python governance/load_catalogue.py"""
import os
import psycopg2
import yaml

chemin = os.path.join(os.path.dirname(__file__), "catalogue.yml")
tables = yaml.safe_load(open(chemin, encoding="utf-8"))["tables"]
with psycopg2.connect(host=os.getenv("PG_HOST", "postgres"), dbname=os.getenv("PG_DB", "serving"),
                      user=os.getenv("PG_USER", "pharma"), password=os.getenv("PG_PASSWORD", "pharma")) as c:
    cur = c.cursor()
    cur.execute("""CREATE TABLE IF NOT EXISTS catalogue_tables (nom TEXT PRIMARY KEY, couche TEXT, description TEXT,
                   proprietaire TEXT, sensibilite TEXT, retention TEXT)""")
    cur.execute("CREATE TABLE IF NOT EXISTS catalogue_lignage (source TEXT, cible TEXT)")
    cur.execute("TRUNCATE catalogue_tables, catalogue_lignage")
    for t in tables:
        cur.execute("INSERT INTO catalogue_tables VALUES (%s,%s,%s,%s,%s,%s)",
                    (t["nom"], t["couche"], t["description"], t["proprietaire"], t["sensibilite"], t["retention"]))
        for s in t["sources"]:
            cur.execute("INSERT INTO catalogue_lignage VALUES (%s,%s)", (s, t["nom"]))
print(len(tables), "tables dans le catalogue")
