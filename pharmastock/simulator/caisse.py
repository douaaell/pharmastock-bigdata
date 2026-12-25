"""Simule l'activité des caisses : ventes, baisse du stock, commandes fournisseurs qui avancent
et commandes annulées (donc supprimées). Chaque écriture devient un événement Debezium."""
import argparse, os, random, time
import pymysql

STATUTS = ["CREEE", "ENVOYEE", "EN_TRANSIT", "RECUE"]


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--hote", default=os.getenv("MYSQL_HOST", "mysql"))
    a.add_argument("--rythme", type=float, default=float(os.getenv("CAISSE_RYTHME", "2")), help="ventes par seconde")
    a.add_argument("--annulation", type=float, default=0.03)
    a = a.parse_args()
    c = pymysql.connect(host=a.hote, user="root", password="debezium", database="pharma", autocommit=True)
    cur = c.cursor()
    cur.execute("SELECT MAX(pharmacie_id), MAX(produit_id) FROM stock")
    P, N = cur.fetchone()
    rnd = random.Random()
    print(f"caisse démarrée : {P} pharmacies, {N} produits")
    while True:
        ph, pr, q = rnd.randint(1, P), rnd.randint(1, N), rnd.choice([1, 1, 1, 2, 3])
        cur.execute("SELECT quantite, seuil FROM stock WHERE pharmacie_id=%s AND produit_id=%s", (ph, pr))
        ligne = cur.fetchone()
        if ligne and ligne[0] >= q:
            cur.execute("INSERT INTO ventes (date_vente, pharmacie_id, produit_id, quantite, patient_id) "
                        "VALUES (CURDATE(), %s, %s, %s, %s)", (ph, pr, q, f"P{rnd.randint(0, 19999):05d}"))
            cur.execute("UPDATE stock SET quantite = quantite - %s, maj_le = NOW() "
                        "WHERE pharmacie_id=%s AND produit_id=%s", (q, ph, pr))
            if ligne[0] - q <= ligne[1]:   # sous le point de commande
                cur.execute("SELECT COUNT(*) FROM commandes_fournisseurs WHERE pharmacie_id=%s AND produit_id=%s "
                            "AND statut IN ('CREEE','ENVOYEE','EN_TRANSIT')", (ph, pr))
                if cur.fetchone()[0] == 0:
                    cur.execute("INSERT INTO commandes_fournisseurs (pharmacie_id, produit_id, quantite, statut, date_prevue) "
                                "VALUES (%s,%s,%s,'CREEE', DATE_ADD(CURDATE(), INTERVAL 4 DAY))", (ph, pr, max(ligne[1] * 3, 10)))
        # une commande avance dans son cycle de vie, ou est annulée puis supprimée
        cur.execute("SELECT commande_id, statut, quantite, pharmacie_id, produit_id FROM commandes_fournisseurs "
                    "WHERE statut <> 'RECUE' ORDER BY RAND() LIMIT 1")
        cmd = cur.fetchone()
        if cmd:
            if rnd.random() < a.annulation:
                cur.execute("UPDATE commandes_fournisseurs SET statut='ANNULEE' WHERE commande_id=%s", (cmd[0],))
                cur.execute("DELETE FROM commandes_fournisseurs WHERE commande_id=%s", (cmd[0],))
            else:
                suivant = STATUTS[STATUTS.index(cmd[1]) + 1] if cmd[1] in STATUTS[:-1] else "RECUE"
                cur.execute("UPDATE commandes_fournisseurs SET statut=%s WHERE commande_id=%s", (suivant, cmd[0]))
                if suivant == "RECUE":
                    cur.execute("UPDATE stock SET quantite = quantite + %s, maj_le = NOW() "
                                "WHERE pharmacie_id=%s AND produit_id=%s", (cmd[2], cmd[3], cmd[4]))
        time.sleep(1.0 / a.rythme)


if __name__ == "__main__":
    main()
