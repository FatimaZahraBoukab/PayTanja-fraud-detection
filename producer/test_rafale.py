#!/usr/bin/env python3
"""Injecte une rafale contrôlée : N transactions d'une même carte, envoyées d'un coup."""
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from pseudo import pseudonymiser

carte = sys.argv[1] if len(sys.argv) > 1 else "CTEST"
nb = int(sys.argv[2]) if len(sys.argv) > 2 else 7

carte = pseudonymiser(carte)
p = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096"),
              "acks": "all", "enable.idempotence": True})
for _ in range(nb):
    tx = {"tx_id": str(uuid.uuid4()), "carte_id": carte, "marchand_id": "M001",
          "ville": "Tanger", "lat": 35.7595, "lon": -5.834, "montant": 50.0,
          "devise": "MAD",
          "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
          "fraude_injectee": "rafale"}
    p.produce("transactions", key=carte, value=json.dumps(tx))
p.flush(10)
print(f"{nb} transactions envoyées pour la carte {carte}")
