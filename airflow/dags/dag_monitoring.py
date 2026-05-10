"""
DAG Monitoring — toutes les heures
Vérifie que le pipeline tourne bien et alerte en cas de problème.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta, datetime
import logging

default_args = {
    'owner':       'equipe_iasd',
    'retries':     1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    dag_id='amazon_reviews_monitoring',
    description='Surveillance horaire du pipeline',
    default_args=default_args,
    schedule_interval='0 * * * *',   # chaque heure
    start_date=days_ago(1),
    catchup=False,
    tags=['monitoring', 'alertes'],
)


def surveiller_pipeline(**context):
    """
    Vérifie :
    1. MongoDB accessible + prédictions récentes dans streaming_predictions
    2. Topic Kafka 'amazon-reviews' présent
    3. Lève une exception si anomalie → Airflow marque la tâche en FAILED
    """
    from pymongo import MongoClient
    from kafka import KafkaAdminClient
    from kafka.errors import KafkaError

    alertes = []

    # ── MongoDB ───────────────────────────────────────────────────────────────
    try:
        client = MongoClient("mongodb://mongodb:27017/", serverSelectionTimeoutMS=5000)
        client.server_info()
        db = client["amazon_reviews"]

        total = db["streaming_predictions"].count_documents({})
        logging.info("MongoDB OK : %d prédictions totales dans streaming_predictions", total)

        # Prédictions des 2 dernières heures
        # Le champ 'timestamp' est stocké en ISO string par le producer
        deux_heures = (datetime.now().timestamp() - 7200)
        ts_iso = datetime.fromtimestamp(deux_heures).isoformat()

        recentes = db["streaming_predictions"].count_documents({
            "timestamp": {"$gte": ts_iso}
        })

        if recentes == 0:
            alertes.append(
                "ALERTE : Aucune prédiction dans streaming_predictions depuis 2 heures "
                f"(total = {total})"
            )
        else:
            logging.info("%d prédictions dans les 2 dernières heures — OK", recentes)

        # Vérifier aussi que le modèle a bien été évalué
        best = db["model_comparison"].find_one(sort=[("test_f1", -1)])
        if best:
            logging.info("Meilleur modèle : %s (F1=%.4f)", best.get("model"), best.get("test_f1", 0))
        else:
            alertes.append("ALERTE : Aucun résultat dans model_comparison — modèle jamais entraîné ?")

        client.close()

    except Exception as e:
        alertes.append(f"CRITIQUE : MongoDB inaccessible — {e}")

    # ── Kafka ─────────────────────────────────────────────────────────────────
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=['kafka:29092'],
            request_timeout_ms=5000
        )
        topics = admin.list_topics()

        if 'amazon-reviews' not in topics:
            alertes.append("ALERTE : Topic Kafka 'amazon-reviews' introuvable")
        else:
            logging.info("Kafka OK : topic 'amazon-reviews' présent")

        admin.close()

    except KafkaError as e:
        alertes.append(f"CRITIQUE : Kafka inaccessible — {e}")

    # ── Rapport ───────────────────────────────────────────────────────────────
    if alertes:
        msg = "\n".join(alertes)
        logging.error("PROBLÈMES DÉTECTÉS :\n%s", msg)
        raise RuntimeError(f"Monitoring : {len(alertes)} problème(s) détecté(s)\n{msg}")

    logging.info("✅ Monitoring OK — tous les services fonctionnent normalement")
    return "OK"


monitoring_task = PythonOperator(
    task_id='surveiller_pipeline',
    python_callable=surveiller_pipeline,
    dag=dag,
)