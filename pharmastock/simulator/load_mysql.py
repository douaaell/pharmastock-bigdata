"""Remplit MySQL : dimensions, stock courant, commandes ouvertes et les 30 derniers jours de ventes.
Usage : python load_mysql.py --dir /data/out"""
import argparse, os, time
import pandas as pd
import pymysql


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--dir", default="/data/out")
    a.add_argument("--hote", default=os.getenv("MYSQL_HOST", "mysql"))
    a = a.parse_args()
    for _ in range(40):
        try:
            c = pymysql.connect(host=a.hote, user="root", password="debezium", database="pharma", autocommit=True)
            break
        except Exception:
            time.sleep(3)
    cur = c.cursor()
    cur.execute("SELECT COUNT(*) FROM pharmacies")
    if cur.fetchone()[0] > 0:
        print("déjà chargé")
        return

    def charger(table, df, cols):
        sql = f"INSERT INTO {table} ({','.join(cols)}) VALUES ({','.join(['%s'] * len(cols))})"
        lignes = [tuple(None if pd.isna(v) else v for v in r) for r in df[cols].itertuples(index=False, name=None)]
        for i in range(0, len(lignes), 5000):
            cur.executemany(sql, lignes[i:i + 5000])
        print(table, len(lignes))

    d = lambda n: pd.read_csv(os.path.join(a.dir, n))
    charger("pharmacies", d("pharmacies.csv"), ["pharmacie_id", "nom", "ville"])
    charger("produits", d("produits.csv"), ["produit_id", "nom", "categorie", "froid", "critique", "fournisseur_id"])
    charger("stock", d("stock_courant.csv"), ["pharmacie_id", "produit_id", "quantite", "seuil", "maj_le"])
    charger("commandes_fournisseurs", d("commandes_ouvertes.csv"),
            ["pharmacie_id", "produit_id", "quantite", "statut", "date_prevue"])
    # on garde les vente_id de l'historique : le chemin batch et le chemin CDC parlent des mêmes lignes
    charger("ventes", d("ventes_recent_mysql.csv"),
            ["vente_id", "date_vente", "pharmacie_id", "produit_id", "quantite", "patient_id"])


if __name__ == "__main__":
    main()
