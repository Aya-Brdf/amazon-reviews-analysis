import pandas as pd
import json
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from datetime import datetime

TOPIC_NAME    = "amazon-reviews"
KAFKA_SERVERS = ['kafka:29092']
DELAY_SECONDS = 0.5   # 1 message toutes les 0.5s

# ── Connexion Kafka avec retry ────────────────────────────────────────────────
# Sans retry : si Kafka n'est pas encore prêt → crash immédiat
def connect_producer(retries=10, wait=5):
    for attempt in range(1, retries + 1):
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',               # attend confirmation → pas de perte de message
                retries=3,                # retry automatique si envoi échoue
                linger_ms=10,             # petit batch pour meilleur débit
            )
            print(f"✅ Kafka Producer connecté (tentative {attempt})")
            return p
        except NoBrokersAvailable:
            print(f"⏳ Kafka pas encore prêt... tentative {attempt}/{retries} (attente {wait}s)")
            time.sleep(wait)
    raise RuntimeError("❌ Impossible de se connecter à Kafka après plusieurs tentatives")

producer = connect_producer()
print(f"📤 Envoi des messages sur le topic : {TOPIC_NAME}")

# ── Lecture des données ───────────────────────────────────────────────────────
df = pd.read_csv("/data/Reviews.csv").sample(frac=0.1, random_state=42)
df = df.dropna(subset=["Score", "Text"])
df["Summary"] = df["Summary"].fillna("")   # évite les NaN dans Summary
print(f"📦 {len(df)} avis à envoyer...")

# ── Envoi ligne par ligne ─────────────────────────────────────────────────────
sent    = 0
errors  = 0

for idx, row in df.iterrows():
    message = {
        "id":          str(row.get("Id", idx)),
        "product_id":  str(row.get("ProductId", "")),
        "user_id":     str(row.get("UserId", "")),
        "score":       int(row.get("Score", 3)),
        "summary":     str(row.get("Summary", "")),
        "text":        str(row.get("Text", "")),
        "time":        int(row.get("Time", 0)),
        "timestamp":   datetime.now().isoformat()
    }

    try:
        producer.send(
            TOPIC_NAME,
            key=message["product_id"],
            value=message
        )
        sent += 1

        # Affichage propre avec sentiment estimé (pour le suivi)
        score = message["score"]
        emoji = "😊" if score > 3 else ("😡" if score < 3 else "😐")
        print(f"📨 [{sent}] {emoji} Score:{score} | {message['text'][:60]}...")

    except Exception as e:
        errors += 1
        print(f"⚠️  Erreur envoi message {idx}: {e}")

    time.sleep(DELAY_SECONDS)

producer.flush()
print(f"\n✅ Terminé : {sent} messages envoyés, {errors} erreurs")