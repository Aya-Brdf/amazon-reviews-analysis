"""
DAG Principal — Amazon Reviews Pipeline
Entraînement → Producer Kafka → Spark Streaming → Vérification MongoDB
"""

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago
from airflow.exceptions import AirflowException
from airflow.models import Variable
from datetime import timedelta
import os
import logging
import time

# ─────────────────────────────────────────────────────────────────────────────
# Defaults
# ─────────────────────────────────────────────────────────────────────────────
default_args = {
    'owner': 'equipe_iasd',
    'depends_on_past': False,
    'email_on_failure': False,   # mettre True + email si SMTP configuré
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=3),
}

dag = DAG(
    dag_id='amazon_reviews_pipeline',
    description='Pipeline complet Amazon Reviews : Train → Kafka → Streaming → Dashboard',
    default_args=default_args,
    schedule_interval=None,       # manuel — déclencher via l'UI ou l'API
    start_date=days_ago(1),
    catchup=False,
    tags=['big-data', 'kafka', 'spark', 'ml'],
)

# ─────────────────────────────────────────────────────────────────────────────
# 0. Start
# ─────────────────────────────────────────────────────────────────────────────
start = DummyOperator(task_id='start', dag=dag)

# ─────────────────────────────────────────────────────────────────────────────
# 1. Vérifier le CSV
# ─────────────────────────────────────────────────────────────────────────────
def verifier_csv(**context):
    csv_path = '/data/Reviews.csv'
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"ERREUR : {csv_path} introuvable !")
    size_mb = os.path.getsize(csv_path) / (1024 * 1024)
    logging.info(f"✅ CSV trouvé : {csv_path} ({size_mb:.1f} MB)")
    context['ti'].xcom_push(key='csv_size_mb', value=round(size_mb, 1))

verifier_csv_task = PythonOperator(
    task_id='verifier_csv',
    python_callable=verifier_csv,
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 2. Créer le topic Kafka (idempotent)
# ─────────────────────────────────────────────────────────────────────────────
creer_topic = BashOperator(
    task_id='creer_topic_kafka',
    bash_command="""
        echo "Vérification/création du topic Kafka..."
        kafka-topics.sh --bootstrap-server kafka:29092 --list | grep -q "amazon-reviews" \
            && echo "Topic déjà existant" \
            || kafka-topics.sh --create --topic amazon-reviews \
               --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
        echo "✅ Topic amazon-reviews prêt"
    """,
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 3. Décider si on (ré)entraîne — Variable Airflow FORCE_RETRAIN (défaut: false)
# ─────────────────────────────────────────────────────────────────────────────
def choisir_branche(**context):
    """
    Utilise la Variable Airflow FORCE_RETRAIN pour décider.
    Si le modèle n'existe pas encore, on entraîne quand même.
    """
    force = Variable.get("FORCE_RETRAIN", default_var="false").lower() == "true"
    model_existe = os.path.exists('/models/best_model')

    if force or not model_existe:
        logging.info("➡️  Entraînement requis (FORCE_RETRAIN=%s, modèle_existe=%s)", force, model_existe)
        return 'entrainer_modele'
    else:
        logging.info("⏭️  Modèle déjà présent et FORCE_RETRAIN=false — on saute l'entraînement")
        return 'skip_training'

branch_task = BranchPythonOperator(
    task_id='choisir_entrainement',
    python_callable=choisir_branche,
    dag=dag,
)

entrainer_modele = BashOperator(
    task_id='entrainer_modele',
    bash_command="""
        echo "🚀 Lancement de l'entraînement Spark ML..."
        spark-submit \
            --master local[2] \
            --driver-memory 3g \
            --executor-memory 2g \
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
            /spark_scripts/train_model.py
        echo "✅ Entraînement terminé"
    """,
    execution_timeout=timedelta(minutes=60),
    dag=dag,
)

skip_training = DummyOperator(task_id='skip_training', dag=dag)

# Point de jonction après le branchement
join_after_train = DummyOperator(
    task_id='join_after_train',
    trigger_rule='none_failed_min_one_success',  # continue que l'on ait entraîné ou sauté
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 4. Lancer le Producer Kafka
# ─────────────────────────────────────────────────────────────────────────────
lancer_producer = BashOperator(
    task_id='lancer_kafka_producer',
    bash_command="""
        echo "🚀 Lancement du Kafka Producer..."
        # Tuer un éventuel ancien processus
        pkill -f producer.py 2>/dev/null || true
        sleep 2

        # Lancer en arrière-plan dans le bon répertoire
        nohup python /kafka_scripts/producer.py > /tmp/producer.log 2>&1 &
        echo "PID=$!"

        # Laisser le producer démarrer
        sleep 8
        echo "✅ Producer lancé — dernières lignes :"
        tail -5 /tmp/producer.log || true
    """,
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 5. Démarrer Spark Streaming (en arrière-plan)
# ─────────────────────────────────────────────────────────────────────────────
demarrer_streaming = BashOperator(
    task_id='demarrer_spark_streaming',
    bash_command="""
        echo "🚀 Démarrage de Spark Streaming..."
        # Tuer un éventuel ancien job
        pkill -f spark_streaming.py 2>/dev/null || true
        sleep 3

        nohup docker exec spark spark-submit \
            --master local[2] \
            --driver-memory 2g \
            --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
            /spark_scripts/spark_streaming.py > /tmp/streaming.log 2>&1 &
        echo "PID=$!"

        # Attendre que Spark soit initialisé
        sleep 20
        echo "✅ Spark Streaming lancé — dernières lignes :"
        tail -10 /tmp/streaming.log || true
    """,
    execution_timeout=timedelta(minutes=5),
    dag=dag,
)

# ─────────────────────────────────────────────────────────────────────────────
# 6. Vérifier que MongoDB reçoit bien des prédictions
# ─────────────────────────────────────────────────────────────────────────────
def verifier_mongodb(**context):
    """
    Attend jusqu'à MONGODB_CHECK_TIMEOUT_MINUTES (défaut : 7 min)
    que des prédictions apparaissent dans streaming_predictions.
    """
    from pymongo import MongoClient

    timeout_minutes = int(Variable.get("MONGODB_CHECK_TIMEOUT_MINUTES", default_var="7"))
    max_attempts = timeout_minutes * 6   # vérification toutes les 10 s
    count = 0

    client = MongoClient("mongodb://mongodb:27017/", serverSelectionTimeoutMS=10000)
    db = client["amazon_reviews"]

    logging.info("🔍 Vérification MongoDB — timeout %d min (%d tentatives)", timeout_minutes, max_attempts)

    try:
        for i in range(max_attempts):
            count = db["streaming_predictions"].count_documents({})
            logging.info("[%d/%d] streaming_predictions : %d doc(s)", i + 1, max_attempts, count)

            if count > 0:
                logging.info("✅ %d prédictions reçues dans MongoDB", count)
                context['ti'].xcom_push(key='nb_predictions', value=count)
                return count

            if (i + 1) % 6 == 0:
                elapsed = (i + 1) * 10 // 60
                remaining = timeout_minutes - elapsed
                logging.info("⏳ %d min écoulées, %d min restantes", elapsed, remaining)

            time.sleep(10)
    finally:
        client.close()

    raise AirflowException(
        f"❌ Aucune prédiction dans MongoDB après {timeout_minutes} min "
        f"(dernier count = {count}). "
        "Vérifiez que le producer ET le streaming tournent bien."
    )

verifier_mongodb_task = PythonOperator(
    task_id='verifier_mongodb',
    python_callable=verifier_mongodb,
    dag=dag,
    email_on_failure=False,
    email_on_retry=False,
)

# ─────────────────────────────────────────────────────────────────────────────
# 7. Afficher un résumé dans les logs
# ─────────────────────────────────────────────────────────────────────────────
def afficher_resume(**context):
    ti = context['ti']
    nb = ti.xcom_pull(task_ids='verifier_mongodb', key='nb_predictions') or 0
    csv_mb = ti.xcom_pull(task_ids='verifier_csv', key='csv_size_mb') or '?'
    logging.info("=" * 60)
    logging.info("🎉 PIPELINE TERMINÉ AVEC SUCCÈS")
    logging.info("   CSV traité   : %s MB", csv_mb)
    logging.info("   Prédictions  : %d dans MongoDB", nb)
    logging.info("   Dashboard    : http://localhost:5000")
    logging.info("=" * 60)

resume_task = PythonOperator(
    task_id='afficher_resume',
    python_callable=afficher_resume,
    dag=dag,
)

end = DummyOperator(task_id='end', dag=dag, trigger_rule='all_done')

# ─────────────────────────────────────────────────────────────────────────────
# Dépendances
# ─────────────────────────────────────────────────────────────────────────────

# Chaîne principale jusqu'au branchement
start >> verifier_csv_task >> creer_topic >> branch_task

# Branchement explicite (syntaxe compatible Airflow 2.8)
branch_task >> entrainer_modele
branch_task >> skip_training

# Convergence
entrainer_modele >> join_after_train
skip_training    >> join_after_train

# Suite linéaire
join_after_train >> lancer_producer >> demarrer_streaming
demarrer_streaming >> verifier_mongodb_task >> resume_task >> end