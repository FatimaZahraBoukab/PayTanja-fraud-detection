#!/usr/bin/env python3
"""Envoie UNE transaction d'une carte chez un commerçant donné."""
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from pseudo import pseudonymiser

carte, marchand = sys.argv[1], sys.argv[2]
carte = pseudonymiser(carte)
p = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096"),
              "acks": "all", "enable.idempotence": True})
tx = {"tx_id": str(uuid.uuid4()), "carte_id": carte, "marchand_id": marchand,
      "ville": "Tanger", "lat": 35.7595, "lon": -5.834, "montant": 80.0, "devise": "MAD",
      "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
      "fraude_injectee": "commercant_risque" if marchand in ("M096", "M097", "M098", "M099", "M100") else None}
p.produce("transactions", key=carte, value=json.dumps(tx))
print("non livrées :", p.flush(10))
