"""Écrit le débit et le lag Kafka de chaque requête streaming dans Postgres (lu par Grafana)."""
import json
from pyspark.sql.streaming import StreamingQueryListener
from . import config


def _lag(src):
    try:
        fin, dernier = json.loads(src.endOffset), json.loads(src.latestOffset)
        return sum(dernier[t][p] - fin[t][p] for t in dernier for p in dernier[t])
    except Exception:
        return None


class EcouteurPostgres(StreamingQueryListener):
    def onQueryStarted(self, event): pass
    def onQueryIdle(self, event): pass
    def onQueryTerminated(self, event): pass

    def onQueryProgress(self, event):
        try:
            import psycopg2
            p = event.progress
            src = p.sources[0] if p.sources else None
            with psycopg2.connect(host=config.PG_HOTE, dbname=config.PG_BASE,
                                  user=config.PG_USER, password=config.PG_MDP) as c:
                c.cursor().execute(
                    "INSERT INTO stream_metrics(requete, batch_id, lignes_entree, lignes_par_s, lag) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    (p.name, p.batchId, p.numInputRows, p.processedRowsPerSecond,
                     _lag(src) if src else None))
        except Exception as e:  # le monitoring ne doit jamais casser l'ingestion
            print("metrics:", e)
