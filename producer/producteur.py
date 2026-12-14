#!/usr/bin/env python3
"""Générateur de transactions PayTanja -> Kafka (topic 'transactions')."""
import argparse
import os
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from pseudo import pseudonymiser

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096")
TOPIC = "transactions"
NB_CARTES = 500
NB_MARCHANDS = 100

VILLES = {
    "Tanger": (35.7595, -5.8340),
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Fes": (34.0181, -5.0078),
    "Agadir": (30.4278, -9.5981),
}
MARCHANDS = [f"M{i:03d}" for i in range(1, NB_MARCHANDS + 1)]
MARCHANDS_NORMAUX = MARCHANDS[:95]   # M001 à M095
MARCHANDS_RISQUE = MARCHANDS[95:]    # M096 à M100 : liste de surveillance


def construire_cartes(rng):
    """500 cartes, chacune avec une ville habituelle et un montant moyen."""
    cartes = {}
    for i in range(1, NB_CARTES + 1):
        cartes[f"C{i:04d}"] = {
            "ville": rng.choice(list(VILLES)),
            "moyenne": round(rng.uniform(80, 400), 2),
        }
    return cartes


def creer_tx(carte_id, info, rng, montant=None, fraude=None, marchand=None):
    lat, lon = VILLES[info["ville"]]
    if montant is None:
        montant = max(5.0, rng.gauss(info["moyenne"], info["moyenne"] * 0.3))
    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": pseudonymiser(carte_id),   # pseudonyme dès l'ingestion
        "marchand_id": marchand or rng.choice(MARCHANDS_NORMAUX),
        "ville": info["ville"],
        "lat": round(lat + rng.uniform(-0.02, 0.02), 5),
        "lon": round(lon + rng.uniform(-0.02, 0.02), 5),
        "montant": round(montant, 2),
        "devise": "MAD",
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        # Réservé à l'évaluation : les règles de détection ne doivent JAMAIS l'utiliser.
        "fraude_injectee": fraude,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=20, help="transactions/s")
    parser.add_argument("--duree", type=int, default=0, help="secondes (0 = infini)")
    parser.add_argument("--taux-fraude", type=float, default=0.03)
    parser.add_argument("--taux-commercant", type=float, default=0.01)
    parser.add_argument("--seed", type=int, default=None,
                        help="graine du flux (aléatoire si absente)")
    args = parser.parse_args()

    cartes = construire_cartes(random.Random(42))  # profils des 500 cartes : stables
    rng = random.Random(args.seed)                 # flux : différent à chaque lancement
    ids = list(cartes)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",                 # attendre la confirmation des réplicas
        "enable.idempotence": True,    # pas de doublon en cas de réessai
        "linger.ms": 5,                # petit regroupement des messages
        "client.id": "paytanja-producteur",
    })

    stats = {"ok": 0, "ko": 0, "fraudes": 0}

    def rapport(err, msg):
        if err is not None:
            stats["ko"] += 1
            print(f"Erreur d'envoi : {err}")
        else:
            stats["ok"] += 1

    def envoyer(tx):
        # key = carte_id : toutes les transactions d'une carte vont dans la même partition
        producer.produce(TOPIC, key=tx["carte_id"], value=json.dumps(tx),
                         on_delivery=rapport)
        producer.poll(0)
        if tx["fraude_injectee"]:
            stats["fraudes"] += 1

    intervalle = 1.0 / args.rate
    debut = time.time()
    prochain = debut
    dernier_rapport = debut
    print("pseudonymisation de carte_id :", "ACTIVE" if os.environ.get("PSEUDO_KEY") else "INACTIVE")
    print(f"Producteur démarré : {args.rate} tx/s sur le topic '{TOPIC}'. Ctrl+C pour arrêter.")
    try:
        while args.duree == 0 or time.time() - debut < args.duree:
            carte_id = rng.choice(ids)
            info = cartes[carte_id]
            r = rng.random()
            if r < args.taux_fraude / 2:
                # Fraude 1 : montant > 10 fois la moyenne de la carte
                montant = info["moyenne"] * rng.uniform(12, 20)
                envoyer(creer_tx(carte_id, info, rng, montant, "montant_anormal"))
            elif r < args.taux_fraude:
                # Fraude 2 : rafale de 6 à 8 transactions de la même carte
                for _ in range(rng.randint(6, 8)):
                    envoyer(creer_tx(carte_id, info, rng, None, "rafale"))
            elif r < args.taux_fraude + args.taux_commercant:
                # Fraude 3 (bonus) : transaction chez un commerçant de la liste de surveillance
                envoyer(creer_tx(carte_id, info, rng, None, "commercant_risque",
                                 rng.choice(MARCHANDS_RISQUE)))
            else:
                envoyer(creer_tx(carte_id, info, rng))

            prochain += intervalle
            delai = prochain - time.time()
            if delai > 0:
                time.sleep(delai)
            if time.time() - dernier_rapport >= 5:
                print(f"envoyées={stats['ok']} erreurs={stats['ko']} fraudes injectées={stats['fraudes']}")
                dernier_rapport = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        restants = producer.flush(15)
        print(f"Terminé : envoyées={stats['ok']} erreurs={stats['ko']} non livrées={restants} fraudes injectées={stats['fraudes']}")
        if restants:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
