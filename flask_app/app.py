from flask import Flask, render_template, jsonify, request
from pymongo import MongoClient
from collections import defaultdict
import os

app = Flask(__name__)

# ── MongoDB ───────────────────────────────────────────────────────────────────
client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017/"))
db     = client["amazon_reviews"]

SENTIMENT_MAP = {0: "Négatif", 1: "Neutre", 2: "Positif"}
EMOJI_MAP     = {0: "😡",      1: "😐",     2: "😊"}

# ── Routes ────────────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/online')
def online():
    return render_template('online.html')

@app.route('/offline')
def offline():
    return render_template('offline.html')

# ── API : dernières prédictions streaming (live) ──────────────────────────────
@app.route('/api/live')
def api_live():
    docs = list(db["streaming_predictions"].find(
        {}, {"_id": 0, "text": 1, "score": 1, "prediction": 1, "summary": 1,
             "product_id": 1, "timestamp": 1}
    ).sort("_id", -1).limit(20))
    for d in docs:
        p = int(d.get("prediction", 1))
        d["sentiment"] = SENTIMENT_MAP.get(p, "?")
        d["emoji"]     = EMOJI_MAP.get(p, "?")
    return jsonify(docs)

# ── API : stats globales ──────────────────────────────────────────────────────
@app.route('/api/stats')
def api_stats():
    # Batch test predictions (fixed — used by offline dashboard)
    total     = db["test_predictions"].count_documents({})

    # Streaming counts — live, grows as Kafka messages arrive
    streaming = db["streaming_predictions"].count_documents({})
    positifs  = db["streaming_predictions"].count_documents({"prediction": 2.0})
    neutres   = db["streaming_predictions"].count_documents({"prediction": 1.0})
    negatifs  = db["streaming_predictions"].count_documents({"prediction": 0.0})

    return jsonify({
        "total":     total,
        "positifs":  positifs,
        "neutres":   neutres,
        "negatifs":  negatifs,
        "streaming": streaming
    })
# ── API : stats offline (batch test predictions uniquement) ───────────────────
@app.route('/api/stats/offline')
def api_stats_offline():
    total    = db["test_predictions"].count_documents({})
    positifs = db["test_predictions"].count_documents({"prediction": 2.0})
    neutres  = db["test_predictions"].count_documents({"prediction": 1.0})
    negatifs = db["test_predictions"].count_documents({"prediction": 0.0})
    return jsonify({
        "total":    total,
        "positifs": positifs,
        "neutres":  neutres,
        "negatifs": negatifs
    })

# ── API : prédictions offline ─────────────────────────────────────────────────
@app.route('/api/offline')
def api_offline():
    docs = list(db["test_predictions"].find(
        {}, {"_id": 0, "Text": 1, "Score": 1, "prediction": 1, "Summary": 1}
    ).limit(100))
    for d in docs:
        p = int(d.get("prediction", 1))
        d["sentiment"] = SENTIMENT_MAP.get(p, "?")
        d["emoji"]     = EMOJI_MAP.get(p, "?")
    return jsonify(docs)

# ── API : évolution des sentiments par date ───────────────────────────────────
# Demandé explicitement dans le sujet → dashboard offline
@app.route('/api/evolution')
def api_evolution():
    docs = list(db["test_predictions"].find(
        {}, {"_id": 0, "Time": 1, "prediction": 1}
    ))

    # Grouper par mois (timestamp Unix → YYYY-MM)
    from datetime import datetime
    monthly = defaultdict(lambda: {"Positif": 0, "Neutre": 0, "Négatif": 0})

    for d in docs:
        try:
            ts    = int(d.get("Time", 0))
            month = datetime.fromtimestamp(ts).strftime("%Y-%m")
            p     = int(d.get("prediction", 1))
            label = SENTIMENT_MAP.get(p, "Neutre")
            monthly[month][label] += 1
        except Exception:
            continue

    result = [
        {"month": m, **counts}
        for m, counts in sorted(monthly.items())
    ]
    return jsonify(result)

# ── API : analyse par produit ─────────────────────────────────────────────────
# Demandé explicitement dans le sujet → analyse d'un ProductId spécifique
@app.route('/api/product/<product_id>')
def api_product(product_id):
    docs = list(db["test_predictions"].find(
        {"ProductId": product_id},
        {"_id": 0, "Text": 1, "Score": 1, "prediction": 1, "Summary": 1}
    ).limit(50))

    if not docs:
        return jsonify({"error": "Produit non trouvé", "product_id": product_id}), 404

    counts = {"Positif": 0, "Neutre": 0, "Négatif": 0}
    for d in docs:
        p = int(d.get("prediction", 1))
        d["sentiment"] = SENTIMENT_MAP.get(p, "?")
        d["emoji"]     = EMOJI_MAP.get(p, "?")
        counts[d["sentiment"]] += 1

    return jsonify({
        "product_id": product_id,
        "total":      len(docs),
        "counts":     counts,
        "reviews":    docs
    })

# ── API : top produits les mieux / moins bien notés ──────────────────────────
@app.route('/api/top_products')
def api_top_products():
    pipeline = [
        {"$group": {
            "_id": "$ProductId",
            "positifs": {"$sum": {"$cond": [{"$eq": ["$prediction", 2.0]}, 1, 0]}},
            "negatifs": {"$sum": {"$cond": [{"$eq": ["$prediction", 0.0]}, 1, 0]}},
            "total":    {"$sum": 1}
        }},
        {"$match": {"total": {"$gte": 5}}},   # au moins 5 avis
        {"$sort": {"positifs": -1}},
        {"$limit": 10}
    ]
    top = list(db["test_predictions"].aggregate(pipeline))
    for t in top:
        t["product_id"] = t.pop("_id")
    return jsonify(top)

# ── API : comparaison des modèles (pour le dashboard) ────────────────────────
@app.route('/api/models')
def api_models():
    docs = list(db["model_comparison"].find(
        {}, {"_id": 0}
    ).sort("test_f1", -1))
    return jsonify(docs)

# ── API : meilleur modèle (métriques dynamiques pour le dashboard) ────────────
@app.route('/api/best_model')
def api_best_model():
    doc = db["model_comparison"].find_one(
        {}, {"_id": 0}, sort=[("test_f1", -1)]
    )
    return jsonify(doc or {})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)