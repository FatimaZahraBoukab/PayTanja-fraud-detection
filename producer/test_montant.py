#!/usr/bin/env python3
"""Envoie UNE transaction d'une carte avec un montant donné."""
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from pseudo import pseudonymiser

carte = sys.argv[1]
montant = float(sys.argv[2])

carte = pseudonymiser(carte)
p = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096"),
              "acks": "all", "enable.idempotence": True})
tx = {"tx_id": str(uuid.uuid4()), "carte_id": carte, "marchand_id": "M001",
      "ville": "Tanger", "lat": 35.7595, "lon": -5.834, "montant": montant,
      "devise": "MAD",
      "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
      "fraude_injectee": "montant_anormal" if montant > 5000 else None}
p.produce("transactions", key=carte, value=json.dumps(tx))
p.flush(10)
print(f"carte {carte} : montant {montant} envoyé")
