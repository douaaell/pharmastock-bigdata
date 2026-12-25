"""Génère docs/catalogue.md (dictionnaire de données + lignage) depuis catalogue.yml.
Usage : python governance/generate_catalogue.py   (pip install pyyaml)"""
import yaml

c = yaml.safe_load(open("governance/catalogue.yml"))["tables"]
L = ["# Catalogue de données PharmaStock", "",
     "| Table | Couche | Sensibilité | Rétention | Propriétaire | Description |", "|---|---|---|---|---|---|"]
for t in c:
    L.append(f"| {t['nom']} | {t['couche']} | {t['sensibilite']} | {t['retention']} | {t['proprietaire']} | {t['description']} |")
L += ["", "## Lignage (source vers table)", ""]
for t in c:
    for s in t["sources"]:
        L.append(f"- {s} -> {t['nom']}")
open("docs/catalogue.md", "w", encoding="utf-8").write("\n".join(L) + "\n")
print("docs/catalogue.md écrit,", len(c), "tables")
