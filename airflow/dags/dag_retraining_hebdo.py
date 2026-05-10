"""
DAG Réentraînement hebdomadaire — chaque dimanche à 01h00
Réentraîne le modèle avec toutes les données accumulées dans MongoDB.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import logging

default_args = {
    'owner':            'equipe_iasd',
    'retries':          2,
    'retry_delay':      timedelta(minutes=10),
    'email_on_failure': False,   # passer à True si SMTP configuré
}

dag = DAG(
    dag_id='amazon_reviews_retraining_hebdo',
    description='Réentraînement hebdomadaire du modèle ML',
    default_args=default_args,
    schedule_interval='0 1 * * 0',   # dimanche à 01h00
    start_date=days_ago(1),
    catchup=False,
    tags=['ml', 'retraining', 'hebdo'],
)

# ─────────────────────────────────────────────────────────────────────────────
# 1. Exporter les nouvelles données depuis MongoDB
# ─────────────────────────────────────────────────────────────────────────────
def exporter_donnees_mongo(**context):
    """
    Exporte streaming_predictions (données live accumulées) en CSV
    pour être utilisées lors du réentraînement.
    Minimum requis : 1 000 enregistrements.
    """
    from pymongo import MongoClient
    import pandas as pd

    client = MongoClient("mongodb://mongodb:27017/")
    db = client["amazon_reviews"]

    # On prend les prédictions streaming accumulées
    docs = list(db["streaming_predictions"].find({}, {"_id": 0}))
    total = len(docs)
    client.close()

    if total < 1000:
        raise ValueError(
            f"Pas assez de données : {total} enregistrements "
            "(minimum requis : 1 000) — réentraînement annulé"
        )

    df = pd.DataFrame(docs)

    # Renommer pour être compatible avec train_model.py
    rename_map = {
        'id': 'Id', 'product_id': 'ProductId', 'user_id': 'UserId',
        'score': 'Score', 'text': 'Text', 'summary': 'Summary', 'time': 'Time',
    }
    df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

    output_path = '/data/Reviews_streaming_export.csv'
    df.to_csv(output_path, index=False)

    logging.info("✅ %d enregistrements exportés vers %s", total, output_path)
    context['ti'].xcom_push(key='nb_exported', value=total)
    return total


exporter_donnees = PythonOperator(
    task_id='exporter_donnees_mongodb',
    python_callable=exporter_donnees_mongo,
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 2. Backup de l'ancien modèle
# ─────────────────────────────────────────────────────────────────────────────
backup_modele = BashOperator(
    task_id='backup_ancien_modele',
    bash_command="""
        if [ -d /models/best_model ]; then
            BACKUP_DIR="/models/backup_$(date +%Y%m%d_%H%M%S)"
            cp -r /models/best_model "$BACKUP_DIR"
            echo "✅ Backup créé : $BACKUP_DIR"
        else
            echo "ℹ️  Pas de modèle existant à sauvegarder"
        fi
    """,
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 3. Réentraîner (spark-submit en local dans le container Airflow)
# ─────────────────────────────────────────────────────────────────────────────
retrainer_modele = BashOperator(
    task_id='retrainer_modele_spark',
    bash_command="""
        echo "🚀 Lancement du réentraînement complet..."
        spark-submit \
            --master local[2] \
            --driver-memory 3g \
            --executor-memory 2g \
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
            /spark_scripts/train_model.py
        echo "✅ Réentraînement terminé"
    """,
    execution_timeout=timedelta(hours=4),
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 4. Évaluer le nouveau modèle
# ─────────────────────────────────────────────────────────────────────────────
def evaluer_nouveau_modele(**context):
    """
    Lit les métriques du nouveau modèle depuis MongoDB (model_comparison).
    Rollback si accuracy < 0.70.
    """
    from pymongo import MongoClient
    import subprocess

    client = MongoClient("mongodb://mongodb:27017/")
    db = client["amazon_reviews"]
    best = db["model_comparison"].find_one(sort=[("test_f1", -1)])
    client.close()

    if not best:
        logging.warning("Aucune métrique trouvée dans model_comparison — accepté par défaut")
        return None

    accuracy = best.get("test_accuracy", 0)
    f1 = best.get("test_f1", 0)
    logging.info("Nouveau modèle : accuracy=%.4f  F1=%.4f", accuracy, f1)

    if accuracy < 0.70:
        # Rollback vers le dernier backup
        result = subprocess.run(
            "ls -td /models/backup_* 2>/dev/null | head -1",
            shell=True, capture_output=True, text=True
        )
        last_backup = result.stdout.strip()
        if last_backup:
            subprocess.run(f"rm -rf /models/best_model && cp -r {last_backup} /models/best_model", shell=True)
            logging.warning("⚠️  Rollback effectué vers %s", last_backup)

        raise ValueError(
            f"Nouveau modèle insuffisant (accuracy={accuracy:.3f} < 0.70) "
            "— rollback effectué"
        )

    logging.info("✅ Nouveau modèle accepté (accuracy=%.4f)", accuracy)
    return accuracy


evaluer_modele = PythonOperator(
    task_id='evaluer_nouveau_modele',
    python_callable=evaluer_nouveau_modele,
    dag=dag,
)

fin = DummyOperator(task_id='retraining_termine', dag=dag)

# ─────────────────────────────────────────────────────────────────────────────
# Dépendances
# ─────────────────────────────────────────────────────────────────────────────
exporter_donnees >> backup_modele >> retrainer_modele >> evaluer_modele >> fin