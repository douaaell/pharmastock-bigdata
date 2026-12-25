# RGPD dans PharmaStock

Les ventes liées à un patient sont des données de santé (article 9 du RGPD), donc sensibles.

| Principe | Mesure dans le projet |
|---|---|
| Minimisation | pas de nom, de téléphone ni d'adresse ; seul un identifiant patient pseudonymisé est conservé |
| Pseudonymisation | hachage SHA-256 salé. Côté CDC par Debezium (`column.mask.hash.SHA-256.with.salt`), côté fichiers par `data/generate_data.py`. Le sel est dans `.env`, jamais dans le dépôt |
| Limitation de conservation | 24 mois pour les ventes, 90 jours pour les mesures brutes de température (voir `governance/catalogue.yml`), appliquées par `jobs/10_retention.py` |
| Droit à l'effacement | `jobs/08_rgpd_effacement.py` : DELETE dans Silver et Bronze, puis VACUUM pour supprimer les fichiers |
| Contrôle d'accès | rôles pharmacien, logistique, data, DPO et filtre de ligne par pharmacie (`governance/roles.sql`) |
| Traçabilité | table `audit_rgpd` (date, action, nombre de lignes) et lignage dans le catalogue |

Limites à écrire dans le rapport :
- Le time travel Delta permet de relire une version ancienne tant que VACUUM n'a pas tourné : l'effacement n'est effectif qu'après.
- Un hash salé reste une pseudonymisation, pas une anonymisation : le DPO doit gérer le sel comme un secret.
- Le hash Debezium et le hash Python du fichier historique ont le même principe mais il faut vérifier qu'ils
  donnent la même valeur pour un même patient avant de s'en servir pour l'effacement croisé.
