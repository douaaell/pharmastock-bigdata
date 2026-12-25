"""Simule les capteurs de température : une mesure par frigo toutes les INTERVALLE secondes,
publiée dans le topic Kafka "temperatures". Option --panne : un frigo dérive au-dessus de 8 °C,
et de temps en temps un capteur renvoie une valeur aberrante (pour tester la quarantaine)."""
import argparse, json, os, random, time
from datetime import datetime, timezone
from confluent_kafka import Producer


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--kafka", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    a.add_argument("--frigos", type=int, default=24)
    a.add_argument("--intervalle", type=float, default=float(os.getenv("CAPTEUR_INTERVALLE", "5")))
    a.add_argument("--panne", type=int, default=0, help="frigo_id qui dérive (0 = aucun)")
    a.add_argument("--panne-apres", type=int, default=120, help="secondes avant le début de la panne")
    a = a.parse_args()
    p = Producer({"bootstrap.servers": a.kafka, "enable.idempotence": True, "acks": "all"})
    temp = {f: random.uniform(4.0, 6.0) for f in range(1, a.frigos + 1)}
    debut = time.time()
    while True:
        for f in range(1, a.frigos + 1):
            if a.panne == f and time.time() - debut > a.panne_apres:
                temp[f] = min(temp[f] + random.uniform(0.05, 0.25), 15)      # la température monte
            else:
                temp[f] += random.gauss(0, 0.15) + (5.0 - temp[f]) * 0.05    # retour vers 5 °C
            v = round(temp[f], 2)
            if random.random() < 0.0005:
                v = 85.0                                                      # capteur défaillant
            msg = {"frigo_id": f, "pharmacie_id": (f - 1) // 2 + 1,
                   "ts": datetime.now(timezone.utc).isoformat(), "temperature": v}
            p.produce("temperatures", key=str(f), value=json.dumps(msg))
        p.poll(0)
        p.flush()
        time.sleep(a.intervalle)


if __name__ == "__main__":
    main()
