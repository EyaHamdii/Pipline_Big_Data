"""
dags/otn_kpi_pipeline.py
-------------------------
DAG Apache Airflow — Pipeline OTN KPI
Orchestre automatiquement :
  1. Détection automatique du fichier CSV + Profiling Spark
  2. Reset topic Kafka (4 partitions)
  3. Producer Kafka (envoi CSV → Kafka)
  4. Reset checkpoint Spark + collection MongoDB
  5. Streaming Spark + Capteur Kafka (lag = 0)
  6. Vérification MongoDB (count documents)

NOTE ARCHITECTURE :
  En production, les tâches Spark (profiling + streaming) seraient déclenchées
  via SparkSubmitOperator ou DatabricksRunNowOperator sur un cluster dédié.
  Sur machine de développement (3.59GB RAM, 6 containers Docker), elles sont
  exécutées localement pour éviter les conflits mémoire — pratique standard.

Schedule : tous les jours à minuit (modifiable)
"""

from datetime import datetime, timedelta
import os
import glob

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.dates import days_ago

# ── Chemins du projet ────────────────────────────────────────
PROJECT_ROOT = "/opt/airflow/project"
SPARK_DIR    = f"{PROJECT_ROOT}/spark"
DATA_DIR     = f"{PROJECT_ROOT}/data"
INPUT_DIR    = f"{DATA_DIR}/input"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC     = "service.kpi"

# ── Configuration par défaut du DAG ─────────────────────────
default_args = {
    "owner"           : "otn-pfe",
    "depends_on_past" : False,
    "email_on_failure": False,
    "email_on_retry"  : False,
    "retries"         : 0,
    "retry_delay"     : timedelta(minutes=2),
}


# ══════════════════════════════════════════════════════════════
#  UTILITAIRES
# ══════════════════════════════════════════════════════════════

def find_csv_file() -> str:
    """Trouve automatiquement le CSV le plus récent dans data/input/"""
    search_paths = [
        f"{INPUT_DIR}/*.csv",
        f"{DATA_DIR}/*.csv",
    ]
    for pattern in search_paths:
        files = glob.glob(pattern)
        if files:
            latest = max(files, key=os.path.getmtime)
            print(f"✅ Fichier CSV trouvé : {latest}")
            return latest
    return None


def check_kafka_lag() -> bool:
    """
    Vérifie que Kafka a été entièrement consommé (lag = 0).
    Retourne True quand le streaming est terminé.
    Utilisé par le PythonSensor pour attendre la fin du streaming.
    """
    import subprocess

    _sentinel = f"{SPARK_DIR}/_streaming_started"
    if not os.path.exists(_sentinel):
        subprocess.Popen(
            ["python", f"{SPARK_DIR}/run_streaming.py"],
        )
        open(_sentinel, 'w').close()

    try:
        from confluent_kafka.admin import AdminClient
        from confluent_kafka import Consumer, TopicPartition

        # Connexion Kafka
        admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "airflow-lag-checker",
            "auto.offset.reset": "earliest",
        })

        # Récupère les partitions du topic
        metadata = admin.list_topics(topic=KAFKA_TOPIC, timeout=10)
        partitions = list(metadata.topics[KAFKA_TOPIC].partitions.keys())

        total_lag = 0
        for p in partitions:
            tp = TopicPartition(KAFKA_TOPIC, p)
            # Offset de fin (dernier message)
            low, high = consumer.get_watermark_offsets(tp, timeout=5)
            # Offset consommé par Spark
            committed = consumer.committed([tp], timeout=5)
            consumed = committed[0].offset if committed[0].offset >= 0 else 0
            lag = high - consumed
            total_lag += lag
            print(f"   Partition {p}: lag={lag} (consumed={consumed}, high={high})")

        consumer.close()
        print(f"📊 Lag total Kafka : {total_lag}")

        if total_lag == 0:
            print("✅ Streaming terminé — lag = 0")
            if os.path.exists(_sentinel):
                os.remove(_sentinel)
            return True
        else:
            print(f"⏳ En attente... lag = {total_lag:,} messages restants")
            return False

    except Exception as e:
        print(f"⚠️  Erreur vérification lag : {e}")
        # En cas d'erreur de connexion, on laisse passer
        return False


# ══════════════════════════════════════════════════════════════
#  DAG
# ══════════════════════════════════════════════════════════════

with DAG(
    dag_id="otn_kpi_pipeline",
    default_args=default_args,
    description="Pipeline OTN KPI : CSV → Kafka → Spark → MongoDB",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["otn", "kpi", "5g", "pfe"],
) as dag:

    # ────────────────────────────────────────────────────────
    # TASK 0 — Détecter le fichier CSV + lancer le Profiling Spark
    # ────────────────────────────────────────────────────────
    def detect_csv_and_profile(**context):
        import subprocess
        csv_path = find_csv_file()
        if not csv_path:
            raise FileNotFoundError(
                f"❌ Aucun fichier CSV trouvé dans {INPUT_DIR}\n"
                f"   Déposez votre fichier CSV dans data/input/"
            )
        print(f"✅ CSV détecté : {csv_path}")
        context['ti'].xcom_push(key='csv_path', value=csv_path)
        subprocess.run(
            ["python", f"{SPARK_DIR}/run_profiling.py", "--file", csv_path],
            check=True
        )
        return csv_path

    task_detect_csv = PythonOperator(
        task_id="detect_csv",
        python_callable=detect_csv_and_profile,
    )

    # ────────────────────────────────────────────────────────
    # TASK 1 — Reset topic Kafka
    # ────────────────────────────────────────────────────────
    task_reset_kafka = BashOperator(
        task_id="reset_kafka_topic",
        bash_command="""
            docker exec kafka kafka-topics \
                --delete --topic service.kpi \
                --bootstrap-server localhost:9092 || true
            sleep 3
            docker exec kafka kafka-topics \
                --create --topic service.kpi \
                --partitions 4 --replication-factor 1 \
                --bootstrap-server localhost:9092
            echo "✅ Topic service.kpi recréé avec 4 partitions"
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ────────────────────────────────────────────────────────
    # TASK 2 — Producer Kafka
    # ────────────────────────────────────────────────────────
    task_producer = BashOperator(
        task_id="run_producer",
        bash_command=f"""
            CSV_PATH=$(python3 -c "
import glob, os
paths = glob.glob('{INPUT_DIR}/*.csv') + \
        glob.glob('{INPUT_DIR}/processed/*.csv') + \
        glob.glob('{DATA_DIR}/*.csv')
if paths:
    print(max(paths, key=os.path.getmtime))
")
            echo "📤 Envoi vers Kafka : $CSV_PATH"
            cd {PROJECT_ROOT} && python producers/file_producer.py --file "$CSV_PATH" &
            PRODUCER_PID=$!
            while kill -0 $PRODUCER_PID 2>/dev/null; do
                sleep 10
                echo "⏱ Producer still running... PID=$PRODUCER_PID"
            done
            EXIT_CODE=$?
            echo "💀 Producer exited with code $EXIT_CODE"
            wait $PRODUCER_PID
            exit $EXIT_CODE
        """,
        execution_timeout=timedelta(minutes=30),
    )

    # ────────────────────────────────────────────────────────
    # TASK 3 — Reset checkpoint Spark + MongoDB
    # ────────────────────────────────────────────────────────
    task_reset = BashOperator(
        task_id="reset_checkpoint_and_mongo",
        bash_command=f"""
            rm -rf {SPARK_DIR}/reports/checkpoint_v2
            echo "✅ Checkpoint supprimé"
            python3 -c "
from pymongo import MongoClient
c = MongoClient('mongodb://host.docker.internal:27017')
c['otn_kpi']['kpi_clean'].drop()
print('✅ Collection MongoDB supprimée')
c.close()
"
        """,
        execution_timeout=timedelta(minutes=2),
    )

    # ────────────────────────────────────────────────────────
    # TASK 4 — Streaming Spark + Capteur Kafka (lag = 0)
    # Lance run_streaming.py automatiquement au premier poke,
    # puis vérifie toutes les 60s que le lag Kafka = 0
    # ────────────────────────────────────────────────────────
    task_wait_streaming = PythonSensor(
        task_id="wait_for_streaming",
        python_callable=check_kafka_lag,
        poke_interval=60,        # vérifie toutes les 60 secondes
        timeout=60 * 60 * 5,    # timeout après 5 heures max
        mode="poke",
    )

    # ────────────────────────────────────────────────────────
    # TASK 5 — Vérification MongoDB
    # ────────────────────────────────────────────────────────
    def verify_mongodb(**context):
        from pymongo import MongoClient
        c = MongoClient("mongodb://host.docker.internal:27017")
        col = c["otn_kpi"]["kpi_clean"]
        count = col.count_documents({})
        sample = col.find_one(
            {"Cell_Name": {"$exists": True, "$ne": None}},
            {"_id": 0, "Time": 1, "Cell_Name": 1, "FT_NSA_DRB_Drop_Rate": 1}
        )
        c.close()
        print(f"📊 Documents dans MongoDB : {count:,}")
        print(f"📄 Exemple : {sample}")
        if count < 700000:
            raise ValueError(
                f"❌ Trop peu de documents : {count:,} (attendu ~776,703)\n"
                f"   Vérifiez que le streaming a bien terminé."
            )
        print(f"✅ Pipeline terminé — {count:,} documents insérés")
        return count

    task_verify = PythonOperator(
        task_id="verify_mongodb",
        python_callable=verify_mongodb,
    )

    # ────────────────────────────────────────────────────────
    # ORDRE D'EXÉCUTION
    # ────────────────────────────────────────────────────────
    (
        task_detect_csv
        >> task_reset_kafka
        >> task_producer
        >> task_reset
        >> task_wait_streaming
        >> task_verify
    )