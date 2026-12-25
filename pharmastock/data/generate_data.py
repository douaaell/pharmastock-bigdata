"""Génère les données PharmaStock (réalistes, pas réelles) avec une graine fixe.

Simulation jour par jour de chaque couple (pharmacie, produit) : demande aléatoire,
politique de réapprovisionnement avec un point de commande, délai fournisseur variable.
Les ruptures apparaissent quand la demande monte (grippe) ou quand une livraison est en retard.

Sorties dans --out :
  pharmacies.csv, produits.csv, fournisseurs.csv, calendrier.csv
  ventes_historique.csv      (patient pseudonymisé, jamais en clair)
  stock_historique.csv       (stock de fin de journée, un enregistrement par jour et par couple)
  ventes_recent_mysql.csv    (30 derniers jours AVEC patient_id brut : sert uniquement à remplir MySQL)
  stock_courant.csv, commandes_ouvertes.csv  (état à la date de fin, pour MySQL)
"""
import argparse, hashlib, os
import numpy as np
import pandas as pd

CATEGORIES = ["antibiotique", "antalgique", "antihypertenseur", "insuline",
              "vaccin", "vitamines", "dermato", "respiratoire"]
SENSIBLES_GRIPPE = {"antibiotique": 1.8, "antalgique": 1.6, "respiratoire": 2.2}
VILLES = ["Casablanca", "Rabat", "Fès", "Marrakech", "Tanger", "Agadir", "Meknès",
          "Oujda", "Kénitra", "Tétouan", "Safi", "El Jadida"]
# jours fériés fixes + fêtes religieuses (dates approximatives)
FERIES = ["01-01", "01-11", "05-01", "07-30", "08-14", "08-20", "08-21", "11-06", "11-18"]
FERIES_MOBILES = ["2025-03-31", "2025-06-06", "2026-03-20", "2026-05-27", "2026-12-25"]


def sel_hash(sel, valeur):
    return hashlib.sha256((sel + str(valeur)).encode()).hexdigest()


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--pharmacies", type=int, default=12)
    a.add_argument("--produits", type=int, default=300)
    a.add_argument("--jours", type=int, default=730)
    a.add_argument("--fin", default="2026-12-15")
    a.add_argument("--seed", type=int, default=7)
    a.add_argument("--sel", default=os.getenv("PSEUDO_SALT", "changeme"))
    a.add_argument("--out", default="data/out")
    a.add_argument("--depot", default=None, help="dossier de dépôt du fichier fournisseurs du jour")
    a = a.parse_args()
    os.makedirs(a.out, exist_ok=True)
    rng = np.random.default_rng(a.seed)
    P, N, J = a.pharmacies, a.produits, a.jours
    fin = pd.Timestamp(a.fin)
    dates = pd.date_range(fin - pd.Timedelta(days=J - 1), fin)

    # ---- dimensions
    pharmacies = pd.DataFrame({"pharmacie_id": range(1, P + 1),
                               "nom": [f"Pharmacie {i}" for i in range(1, P + 1)],
                               "ville": [VILLES[i % len(VILLES)] for i in range(P)]})
    fournisseurs = pd.DataFrame({"fournisseur_id": range(1, 9),
                                 "nom": [f"Grossiste {i}" for i in range(1, 9)],
                                 "delai_jours": rng.integers(2, 8, 8),
                                 "prix": np.round(rng.uniform(5, 400, 8), 2)})
    cat = rng.choice(CATEGORIES, N)
    produits = pd.DataFrame({
        "produit_id": range(1, N + 1), "nom": [f"Produit {i:03d}" for i in range(1, N + 1)],
        "categorie": cat,
        "froid": np.isin(cat, ["insuline", "vaccin"]).astype(int),
        "critique": np.isin(cat, ["insuline", "antibiotique", "antihypertenseur"]).astype(int),
        "fournisseur_id": rng.integers(1, 9, N)})
    delai = fournisseurs.set_index("fournisseur_id")["delai_jours"].reindex(produits["fournisseur_id"]).to_numpy()

    # ---- calendrier
    feries = {d for d in dates if d.strftime("%m-%d") in FERIES} | {pd.Timestamp(x) for x in FERIES_MOBILES}
    # épidémies de grippe : de novembre à février, par blocs de 1 à 3 semaines
    grippe = np.zeros(len(dates), dtype=int)
    for i, d in enumerate(dates):
        if d.month in (11, 12, 1, 2) and (d.isocalendar().week % 3 != 0):
            grippe[i] = 1
    calendrier = pd.DataFrame({"date": dates.strftime("%Y-%m-%d"),
                               "ferie": [int(d in feries) for d in dates], "grippe": grippe})

    # ---- paramètres de simulation par couple
    taille = P * N
    pid = np.repeat(np.arange(1, P + 1), N)
    prod = np.tile(np.arange(1, N + 1), P)
    taille_pharma = rng.lognormal(0, 0.35, P)[pid - 1]
    moy = rng.gamma(2.0, 0.9, taille) * taille_pharma            # demande moyenne par jour
    mult_grippe = np.array([SENSIBLES_GRIPPE.get(c, 1.0) for c in cat])[prod - 1]
    d_prod = delai[prod - 1]
    seuil = np.ceil(moy * (d_prod + 2)).astype(int)               # point de commande
    qte_cmd = np.ceil(moy * 14).astype(int) + 1
    stock = np.ceil(moy * 12).astype(int) + 3
    en_cours = np.zeros(taille, dtype=int)                        # quantité commandée en attente
    arrivee = np.full(taille, -1)                                 # indice du jour d'arrivée

    patients = np.array([sel_hash(a.sel, i) for i in range(20000)])
    ventes_f = os.path.join(a.out, "ventes_historique.csv")
    stock_f = os.path.join(a.out, "stock_historique.csv")
    for f in (ventes_f, stock_f):
        if os.path.exists(f):
            os.remove(f)
    recent, vid = [], 0
    bloc_v, bloc_s = [], []
    debut_recent = len(dates) - 30

    for t, d in enumerate(dates):
        recu = (arrivee == t)
        stock = stock + np.where(recu, en_cours, 0)
        en_cours = np.where(recu, 0, en_cours)
        arrivee = np.where(recu, -1, arrivee)
        m = moy * np.where(grippe[t] == 1, mult_grippe, 1.0)
        if d in feries:
            m = m * 0.6
        elif (d + pd.Timedelta(days=1)) in feries or (d + pd.Timedelta(days=2)) in feries:
            m = m * 1.3
        dem = rng.poisson(m)
        vendu = np.minimum(stock, dem)
        stock = stock - vendu
        # commande si le stock + l'attendu passe sous le point de commande
        cmd = (stock + en_cours <= seuil) & (arrivee < 0)
        retard = np.where(rng.random(taille) < 0.25, rng.integers(1, 5, taille), 0)
        arrivee = np.where(cmd, t + d_prod + retard, arrivee)
        en_cours = np.where(cmd, qte_cmd, en_cours)

        ds = d.strftime("%Y-%m-%d")
        bloc_s.append(pd.DataFrame({"pharmacie_id": pid, "produit_id": prod, "date": ds,
                                    "stock_fin": stock, "commande_en_cours": (en_cours > 0).astype(int)}))
        idx = np.nonzero(vendu > 0)[0]
        n = len(idx)
        pat_num = rng.integers(0, 20000, n)
        df = pd.DataFrame({"vente_id": np.arange(vid + 1, vid + n + 1), "date_vente": ds,
                           "pharmacie_id": pid[idx], "produit_id": prod[idx], "quantite": vendu[idx],
                           "patient_hash": patients[pat_num]})
        vid += n
        bloc_v.append(df)
        if t >= debut_recent:
            r = df.drop(columns="patient_hash").copy()
            r["patient_id"] = [f"P{x:05d}" for x in pat_num]
            recent.append(r)
        if (t + 1) % 60 == 0 or t == len(dates) - 1:
            pd.concat(bloc_v).to_csv(ventes_f, mode="a", index=False, header=not os.path.exists(ventes_f))
            pd.concat(bloc_s).to_csv(stock_f, mode="a", index=False, header=not os.path.exists(stock_f))
            bloc_v, bloc_s = [], []

    pd.concat(recent).to_csv(os.path.join(a.out, "ventes_recent_mysql.csv"), index=False)
    pd.DataFrame({"pharmacie_id": pid, "produit_id": prod, "quantite": stock, "seuil": seuil,
                  "maj_le": fin.strftime("%Y-%m-%d 23:59:00")}).to_csv(
        os.path.join(a.out, "stock_courant.csv"), index=False)
    ouv = np.nonzero(en_cours > 0)[0]
    pd.DataFrame({"pharmacie_id": pid[ouv], "produit_id": prod[ouv], "quantite": en_cours[ouv],
                  "statut": "ENVOYEE",
                  "date_prevue": [(dates[0] + pd.Timedelta(days=int(arrivee[i]))).strftime("%Y-%m-%d")
                                  for i in ouv]}).to_csv(os.path.join(a.out, "commandes_ouvertes.csv"), index=False)
    pharmacies.to_csv(os.path.join(a.out, "pharmacies.csv"), index=False)
    produits.to_csv(os.path.join(a.out, "produits.csv"), index=False)
    fournisseurs.to_csv(os.path.join(a.out, "fournisseurs.csv"), index=False)
    calendrier.to_csv(os.path.join(a.out, "calendrier.csv"), index=False)

    if a.depot:   # dépôt "nocturne" du fournisseur : fichier + marqueur .done
        os.makedirs(a.depot, exist_ok=True)
        jour = pd.Timestamp.today().strftime("%Y-%m-%d")
        fournisseurs.to_csv(os.path.join(a.depot, f"fournisseurs_{jour}.csv"), index=False)
        open(os.path.join(a.depot, f"fournisseurs_{jour}.done"), "w").close()
    print(f"ventes: {vid} lignes, stock: {len(dates) * taille} lignes, dossier: {a.out}")


if __name__ == "__main__":
    main()
