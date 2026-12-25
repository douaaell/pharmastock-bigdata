"""Contrôles Great Expectations (GX Core 1.x) appliqués à l'entrée de Silver."""
import great_expectations as gx
import great_expectations.expectations as gxe
from . import config

REGLES = {
    "ventes": lambda: [
        gxe.ExpectColumnValuesToNotBeNull(column="vente_id"),
        gxe.ExpectColumnValuesToBeUnique(column="vente_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="produit_id"),
        gxe.ExpectColumnValuesToBeBetween(column="quantite", min_value=1, max_value=1000)],
    "stock_hist": lambda: [
        gxe.ExpectColumnValuesToNotBeNull(column="produit_id"),
        gxe.ExpectColumnValuesToBeBetween(column="stock_fin", min_value=0, max_value=100000)],
    "stock_live": lambda: [
        gxe.ExpectColumnValuesToNotBeNull(column="produit_id"),
        gxe.ExpectColumnValuesToBeBetween(column="quantite", min_value=0, max_value=100000)],
    "commandes_live": lambda: [
        gxe.ExpectColumnValuesToNotBeNull(column="commande_id"),
        gxe.ExpectColumnValuesToBeUnique(column="commande_id"),
        gxe.ExpectColumnValuesToBeInSet(column="statut",
            value_set=["CREEE", "ENVOYEE", "EN_TRANSIT", "RECUE", "ANNULEE"])],
    "fournisseurs": lambda: [
        gxe.ExpectColumnValuesToBeBetween(column="delai_jours", min_value=1, max_value=60),
        gxe.ExpectColumnValuesToBeBetween(column="prix", min_value=0.01, max_value=100000)],
    "temperatures": lambda: [
        gxe.ExpectColumnValuesToNotBeNull(column="frigo_id"),
        gxe.ExpectColumnValuesToBeBetween(column="temperature", min_value=-5, max_value=30)],
}
REGLES["ventes_live"] = REGLES["ventes"]

_ctx = None
_vd = {}


def _definition(nom):
    global _ctx
    if _ctx is None:
        _ctx = gx.get_context()
        _ctx.data_sources.add_spark(name="lakehouse")
    if nom not in _vd:
        src = _ctx.data_sources.get("lakehouse")
        actif = src.add_dataframe_asset(name=nom)
        bd = actif.add_batch_definition_whole_dataframe(f"{nom}_complet")
        suite = _ctx.suites.add(gx.ExpectationSuite(name=f"suite_{nom}"))
        for e in REGLES[nom]():
            suite.add_expectation(e)
        _vd[nom] = _ctx.validation_definitions.add(
            gx.ValidationDefinition(name=f"vd_{nom}", data=bd, suite=suite))
    return _vd[nom]


def valider(nom, df):
    """Retourne (succès global, liste de (règle, ok, nb_non_conformes))."""
    res = _definition(nom).run(batch_parameters={"dataframe": df})
    detail = [(r.expectation_config.type, r.success, r.result.get("unexpected_count"))
              for r in res.results]
    return res.success, detail
