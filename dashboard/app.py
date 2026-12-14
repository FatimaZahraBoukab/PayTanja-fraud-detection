"""Tableau de bord temps réel PayTanja : alertes (topic Kafka) et dernières transactions d'une carte (Cassandra)."""
import json
import os
import threading
import time
from collections import deque

import pandas as pd
import streamlit as st
from pseudo import pseudonymiser
from cassandra.cluster import Cluster
from confluent_kafka import Consumer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
CASSANDRA = os.environ.get("CASSANDRA_HOST", "cassandra-1")
REGLES = ["rafale", "montant_anormal", "commercant_risque"]

st.set_page_config(page_title="PayTanja - alertes", layout="wide")
st.title("PayTanja : détection de fraude en temps réel")


@st.cache_resource
def demarrer_consommateur():
    alertes = deque(maxlen=3000)

    def boucle():
        c = Consumer({"bootstrap.servers": BOOTSTRAP,
                      "group.id": f"dashboard-{int(time.time())}",
                      "auto.offset.reset": "earliest",
                      "enable.auto.commit": False})
        c.subscribe(["alertes"])
        while True:
            m = c.poll(0.5)
            if m is None or m.error():
                continue
            try:
                alertes.append(json.loads(m.value()))
            except ValueError:
                pass

    threading.Thread(target=boucle, daemon=True).start()
    return alertes


@st.cache_resource
def session_cassandra():
    return Cluster([CASSANDRA]).connect("paytanja")


alertes = demarrer_consommateur()
fenetre = st.sidebar.slider("Fenêtre d'affichage (minutes)", 1, 60, 10)


@st.fragment(run_every="2s")
def tableau_de_bord():
    if not alertes:
        st.info("En attente d'alertes...")
        return
    df = pd.DataFrame(list(alertes))
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    df["alerte_time"] = pd.to_datetime(df["alerte_time"], utc=True)
    df["latence_s"] = (df["alerte_time"] - df["event_time"]).dt.total_seconds()
    recent = df[df["alerte_time"] >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=fenetre)]

    colonnes = st.columns(4)
    colonnes[0].metric(f"Alertes ({fenetre} min)", len(recent))
    for col, regle in zip(colonnes[1:], REGLES):
        col.metric(regle, int((recent["regle"] == regle).sum()))
    if len(recent):
        st.caption(f"Latence : moyenne {recent['latence_s'].mean():.2f} s | "
                   f"p95 {recent['latence_s'].quantile(0.95):.2f} s")
        gauche, droite = st.columns([1, 2])
        gauche.bar_chart(recent.groupby("regle").size())
        droite.dataframe(recent.sort_values("alerte_time", ascending=False).head(30)
                         [["alerte_time", "regle", "carte_id", "tx_id", "score"]], hide_index=True)
    else:
        st.info("Aucune alerte dans cette fenêtre.")


tableau_de_bord()

st.subheader("20 dernières transactions d'une carte (Cassandra)")
carte_brute = st.text_input("Numéro de carte (réel)", "C0001")
carte = pseudonymiser(carte_brute.strip()) if carte_brute else ""
st.caption(f"Pseudonyme recherché : {carte}")
if carte:
    lignes = session_cassandra().execute(
        "SELECT event_time, tx_id, marchand_id, ville, montant "
        "FROM transactions_par_carte WHERE carte_id = %s LIMIT 20", [carte.strip()])
    st.dataframe(pd.DataFrame([{**r._asdict(), "montant": float(r.montant)} for r in lignes]), hide_index=True)
