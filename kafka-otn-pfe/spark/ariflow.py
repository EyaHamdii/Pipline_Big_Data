
"""
airflow/dags/otn_kpi_dag.py
----------------------------
DAG Airflow — Pipeline OTN KPI
Orchestre automatiquement toutes les étapes du pipeline Big Data.

Schedule : tous les jours à minuit (configurable)
Ordre des tâches :
    1. Vérification infrastructure (Kafka + MongoDB)
    2. Profiling automatique (si pas de cache)
    3. Ingestion Kafka (Producer)
    4. Transformations Spark Streaming
    5. Vérification MongoDB
    6. Notification succès/échec

Usage :
    1. Installe Airflow : pip install apache-airflow
    2. Copie ce fichier dans ~/airflow/dags/
    3. Lance : airflow standalone
    4. Ouvre : http://localhost:8080
"""

from datetime import datetime, timedelta
import os
import subprocess
import json
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

# ══════════════════════════════════════════════════════════════
#  CONFIGURATION — adapte ces chemins à ta machine
# ══════════════════════════════════════════════════════════════

PROJECT_ROOT   = "C:/Users/eyaha/OneDrive/Desktop/kafka-otn-ingestion/kafka-otn-pfe"
SPARK_DIR      = f"{PROJECT_ROOT}/spark"
CSV_FILE       = f"{PROJECT_ROOT}/data/input/ALL_5G_important_kpi_Query_Result.csv"
PROFILING_CACHE = f"{SPARK_DIR}/reports/profiling_cache.json"
PYTHON_EXE     = "C:/Users/eyaha/AppData/Local/Programs/Python/Python310/python.exe"
MONGO_URI      = "mongodb://localhost:27017"
MONGO_DB       = "otn_kpi"
MONGO_COL      = "kpi_clean"
EXPECTED_DOCS  = 700000  # seuil minimum de documents attendus

logger = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════════════
#  ARGUMENTS PAR DÉFAUT DU DAG
# ══════════════════════════════════════════════════════════════

default_args = {
    "owner":            "eyaha",
    "depends_on_past":  False,
    "start_date":       datetime(2026, 4, 1),
    "email":            ["eyaha@example.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ══════════════════════════════════════════════════════════════
#  TÂCHE 1 — Vérification infrastructure
# ══════════════════════════════════════════════════════════════

def check_infrastructure(**context):
    """
    Vérifie que Kafka et MongoDB sont accessibles
    avant de lancer le pipeline.
    """
    errors = []

    # Vérification Kafka
    try:
        from confluent_kafka.admin import AdminClient
        admin = AdminClient({"bootstrap.servers": "localhost:9092"})
        topics = admin.list_topics(timeout=5)
        logger.info(f"✅ Kafka accessible — {len(topics.topics)} topics trouvés")
    except Exception as e:
        errors.append(f"Kafka inaccessible : {e}")

    # Vérification MongoDB
    try:
        from pymongo import MongoClient
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        client.close()
        logger.info("✅ MongoDB accessible")
    except Exception as e:
        errors.append(f"MongoDB inaccessible : {e}")

    # Vérification fichier CSV
    if not os.path.exists(CSV_FILE):
        errors.append(f"Fichier CSV introuvable : {CSV_FILE}")
    else:
        size_mb = os.path.getsize(CSV_FILE) / (1024 * 1024)
        logger.info(f"✅ Fichier CSV trouvé — {size_mb:.1f} MB")

    if errors:
        raise Exception(
            "Infrastructure non prête :\n" + "\n".join(f"  ❌ {e}" for e in errors)
        )

    logger.info("✅ Infrastructure vérifiée — pipeline prêt")
    return "infrastructure_ok"


# ══════════════════════════════════════════════════════════════
#  TÂCHE 2 — Vérification cache profiling
# ══════════════════════════════════════════════════════════════

def check_profiling_cache(**context):
    """
    Vérifie si le cache profiling existe et est valide.
    Si oui → skip le profiling.
    Si non → lance le profiling.
    """
    if os.path.exists(PROFILING_CACHE):
        try:
            with open(PROFILING_CACHE, "r", encoding="utf-8") as f:
                cache = json.load(f)
            # Vérifie que le cache contient les clés essentielles
            required_keys = ["dup_names", "dup_corr", "missing", "outliers"]
            if all(k in cache for k in required_keys):
                logger.info(f"✅ Cache profiling valide — skip profiling")
                return "skip_profiling"
        except Exception as e:
            logger.warning(f"Cache profiling corrompu : {e} — relance profiling")

    logger.info("📊 Aucun cache valide — lancement du profiling")
    return "run_profiling"


# ══════════════════════════════════════════════════════════════
#  TÂCHE 3 — Profiling Spark
# ══════════════════════════════════════════════════════════════

def run_profiling(**context):
    """Lance le profiling Spark et génère le cache."""
    cmd = [
        PYTHON_EXE,
        f"{SPARK_DIR}/run_profiling.py",
        "--file", CSV_FILE,
    ]
    logger.info(f"🔍 Lancement profiling : {' '.join(cmd)}")

    result = subprocess.run(
        cmd,
        cwd=SPARK_DIR,
        capture_output=True,
        text=True,
        timeout=1800  # 30 minutes max
    )

    if result.returncode != 0:
        raise Exception(
            f"Profiling échoué (code {result.returncode}):\n{result.stderr[-2000:]}"
        )

    logger.info("✅ Profiling terminé")
    logger.info(result.stdout[-1000:])


# ══════════════════════════════════════════════════════════════
#  TÂCHE 4 — Nettoyage Kafka (optionnel)
# ══════════════════════════════════════════════════════════════

def reset_kafka_topic(**context):
    """
    Vide le topic Kafka avant de renvoyer les messages.
    Utile pour éviter les doublons entre deux exécutions.
    """
    try:
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": "localhost:9092"})

        # Supprime et recrée le topic
        admin.delete_topics(["service.kpi"])
        import time
        time.sleep(3)  # attend la suppression effective

        admin.create_topics([
            NewTopic("service.kpi", num_partitions=4, replication_factor=1)
        ])
        logger.info("✅ Topic service.kpi réinitialisé")

    except Exception as e:
        logger.warning(f"Reset Kafka non critique : {e}")


# ══════════════════════════════════════════════════════════════
#  TÂCHE 5 — Producer Kafka
# ══════════════════════════════════════════════════════════════

def run_producer(**context):
    """Envoie le fichier CSV dans Kafka."""
    cmd = [
        PYTHON_EXE,
        f"{PROJECT_ROOT}/producers/file_producer.py",
        "--file", CSV_FILE,
    ]
    logger.info(f"📤 Lancement producer : {' '.join(cmd)}")

    result = subprocess.run(
        cmd,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=1200  # 20 minutes max
    )

    if result.returncode != 0:
        raise Exception(
            f"Producer échoué (code {result.returncode}):\n{result.stderr[-2000:]}"
        )

    # Vérifie que des messages ont bien été envoyés
    if "776 703" not in result.stdout and "Envoyés" not in result.stdout:
        logger.warning("Producer terminé mais résultat non confirmé dans les logs")

    logger.info("✅ Producer terminé — messages dans Kafka")
    logger.info(result.stdout[-500:])


# ══════════════════════════════════════════════════════════════
#  TÂCHE 6 — Spark Streaming
# ══════════════════════════════════════════════════════════════

def run_streaming(**context):
    """
    Lance le Spark Streaming.
    Le streaming s'arrête automatiquement quand tous les messages
    Kafka sont consommés (consumer_timeout_ms).
    """
    # Supprime le checkpoint pour repartir propre
    checkpoint_dir = f"{SPARK_DIR}/reports/checkpoint_v2"
    if os.path.exists(checkpoint_dir):
        import shutil
        shutil.rmtree(checkpoint_dir)
        logger.info("🗑️  Checkpoint supprimé")

    cmd = [
        PYTHON_EXE,
        f"{SPARK_DIR}/run_streaming.py",
        "--csv", CSV_FILE,
        "--batch-interval", "5",
        "--max-offsets", "1000",
    ]
    logger.info(f"⚡ Lancement streaming : {' '.join(cmd)}")

    result = subprocess.run(
        cmd,
        cwd=SPARK_DIR,
        capture_output=True,
        text=True,
        timeout=3600  # 1 heure max
    )

    if result.returncode != 0:
        raise Exception(
            f"Streaming échoué (code {result.returncode}):\n{result.stderr[-2000:]}"
        )

    logger.info("✅ Streaming terminé")

    # Extrait le total inséré depuis les logs
    for line in reversed(result.stdout.split('\n')):
        if "Total inséré" in line or "776" in line:
            logger.info(f"   {line.strip()}")
            break


# ══════════════════════════════════════════════════════════════
#  TÂCHE 7 — Vérification MongoDB
# ══════════════════════════════════════════════════════════════

def verify_mongodb(**context):
    """
    Vérifie que les données ont bien été insérées dans MongoDB.
    Lève une exception si le nombre de documents est insuffisant.
    """
    from pymongo import MongoClient

    client = MongoClient(MONGO_URI)
    collection = client[MONGO_DB][MONGO_COL]

    count = collection.count_documents({})
    client.close()

    logger.info(f"📊 Documents dans MongoDB : {count:,}")

    if count < EXPECTED_DOCS:
        raise Exception(
            f"Nombre de documents insuffisant : {count:,} < {EXPECTED_DOCS:,} attendus"
        )

    # Statistiques rapides
    client = MongoClient(MONGO_URI)
    collection = client[MONGO_DB][MONGO_COL]

    sample = list(collection.find({}, {"_id": 0}).limit(1))
    if sample:
        n_cols = len(sample[0])
        logger.info(f"   Colonnes par document : {n_cols}")
        logger.info(f"   Exemple : {list(sample[0].keys())[:5]}...")

    client.close()

    logger.info(f"✅ Vérification MongoDB OK — {count:,} documents")

    # Pousse le résultat pour la notification
    context['ti'].xcom_push(key='doc_count', value=count)


# ══════════════════════════════════════════════════════════════
#  TÂCHE 8 — Notification succès
# ══════════════════════════════════════════════════════════════

def notify_success(**context):
    """Notification de succès du pipeline."""
    doc_count = context['ti'].xcom_pull(
        task_ids='verify_mongodb', key='doc_count'
    ) or 0

    execution_date = context['execution_date']

    message = f"""
╔══════════════════════════════════════════╗
║   PIPELINE OTN KPI — SUCCÈS ✅           ║
╠══════════════════════════════════════════╣
║  Date       : {execution_date}
║  Documents  : {doc_count:,}
║  Collection : {MONGO_DB}.{MONGO_COL}
║  Étapes     : 7/7 complétées
╚══════════════════════════════════════════╝
    """
    logger.info(message)

    # Ici tu peux ajouter un vrai envoi email/Slack
    # import smtplib ...


def notify_failure(**context):
    """Notification d'échec du pipeline."""
    exception = context.get('exception')
    task_id = context.get('task_instance').task_id

    message = f"""
╔══════════════════════════════════════════╗
║   PIPELINE OTN KPI — ÉCHEC ❌            ║
╠══════════════════════════════════════════╣
║  Tâche échouée : {task_id}
║  Erreur : {str(exception)[:200]}
╚══════════════════════════════════════════╝
    """
    logger.error(message)


# ══════════════════════════════════════════════════════════════
#  DÉFINITION DU DAG
# ══════════════════════════════════════════════════════════════

with DAG(
    dag_id="otn_kpi_pipeline",
    description="Pipeline Big Data OTN/5G — Kafka → Spark → MongoDB",
    default_args=default_args,
    schedule_interval="0 0 * * *",   # tous les jours à minuit
    catchup=False,
    max_active_runs=1,               # une seule exécution à la fois
    tags=["otn", "5g", "kpi", "bigdata", "dataops"],
) as dag:

    # ── Tâche 1 : Vérification infrastructure ────────────────
    t1_check_infra = PythonOperator(
        task_id="check_infrastructure",
        python_callable=check_infrastructure,
        doc_md="""
        Vérifie que Kafka, MongoDB et le fichier CSV sont accessibles.
        Échoue si l'un des services est indisponible.
        """,
    )

    # ── Tâche 2 : Vérification cache profiling ───────────────
    t2_check_cache = BranchPythonOperator(
        task_id="check_profiling_cache",
        python_callable=check_profiling_cache,
        doc_md="""
        Vérifie si le cache profiling existe et est valide.
        Si oui → skip le profiling (gain de temps).
        Si non → lance le profiling complet.
        """,
    )

    # ── Tâche 3a : Profiling Spark ───────────────────────────
    t3a_profiling = PythonOperator(
        task_id="run_profiling",
        python_callable=run_profiling,
        doc_md="""
        Lance run_profiling.py — analyse EDA complète.
        Génère profiling_cache.json et profiling_report.html.
        Durée estimée : 10-15 minutes.
        """,
    )

    # ── Tâche 3b : Skip profiling ────────────────────────────
    t3b_skip = EmptyOperator(
        task_id="skip_profiling",
        doc_md="Cache valide — profiling ignoré pour gagner du temps.",
    )

    # ── Tâche 4 : Reset Kafka ────────────────────────────────
    t4_reset_kafka = PythonOperator(
        task_id="reset_kafka_topic",
        python_callable=reset_kafka_topic,
        trigger_rule=TriggerRule.ONE_SUCCESS,
        doc_md="""
        Réinitialise le topic Kafka pour éviter les doublons.
        S'exécute que le profiling ait tourné ou non.
        """,
    )

    # ── Tâche 5 : Producer ───────────────────────────────────
    t5_producer = PythonOperator(
        task_id="run_producer",
        python_callable=run_producer,
        doc_md="""
        Lance file_producer.py — envoie 776 703 messages dans Kafka.
        Durée estimée : 5 minutes.
        """,
    )

    # ── Tâche 6 : Spark Streaming ────────────────────────────
    t6_streaming = PythonOperator(
        task_id="run_streaming",
        python_callable=run_streaming,
        execution_timeout=timedelta(hours=1),
        doc_md="""
        Lance run_streaming.py — lit Kafka, applique les 5 transformations,
        insère dans MongoDB via pymongo.
        Durée estimée : 18 minutes.
        """,
    )

    # ── Tâche 7 : Vérification MongoDB ───────────────────────
    t7_verify = PythonOperator(
        task_id="verify_mongodb",
        python_callable=verify_mongodb,
        doc_md="""
        Vérifie que MongoDB contient le nombre attendu de documents.
        Échoue si moins de 700 000 documents trouvés.
        """,
    )

    # ── Tâche 8a : Notification succès ───────────────────────
    t8a_success = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        doc_md="Notification de succès du pipeline.",
    )

    # ── Tâche 8b : Notification échec ────────────────────────
    t8b_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=notify_failure,
        trigger_rule=TriggerRule.ONE_FAILED,
        doc_md="Notification d'échec — envoyée si n'importe quelle tâche échoue.",
    )

    # ══════════════════════════════════════════════════════════
    #  ORDRE D'EXÉCUTION (DAG)
    #
    #  t1_check_infra
    #         ↓
    #  t2_check_cache ──→ t3a_profiling ──┐
    #         │                            ↓
    #         └──────→ t3b_skip ──────→ t4_reset_kafka
    #                                      ↓
    #                               t5_producer
    #                                      ↓
    #                               t6_streaming
    #                                      ↓
    #                               t7_verify
    #                                      ↓
    #                    t8a_success ←─────┴─────→ t8b_failure
    #
    # ══════════════════════════════════════════════════════════

    t1_check_infra >> t2_check_cache
    t2_check_cache >> [t3a_profiling, t3b_skip]
    t3a_profiling  >> t4_reset_kafka
    t3b_skip       >> t4_reset_kafka
    t4_reset_kafka >> t5_producer
    t5_producer    >> t6_streaming
    t6_streaming   >> t7_verify
    t7_verify      >> t8a_success
    t7_verify      >> t8b_failure
