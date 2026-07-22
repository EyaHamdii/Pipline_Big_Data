"""
producers/file_producer.py
--------------------------
Kafka Producer principal — Projet PFE OTN
Surveille un dossier, parse tous les fichiers KPI,
publie automatiquement dans le bon topic Kafka.

Usage :
    python producers/file_producer.py                   # Mode watcher (surveille le dossier)
    python producers/file_producer.py --file mon.csv    # Mode fichier unique
"""

import os
import sys
import json
import time
import logging
import argparse
from datetime import datetime
from pathlib import Path
from typing import List, Dict


# Ajout du répertoire racine au path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    PRODUCER_CONFIG, WATCH_FOLDER, SUPPORTED_FORMATS, TOPICS
)
from utils.file_parser import parse_file
from utils.topic_router import detect_topic, log_routing_summary

# ──────────────────────────────────────────────
#  Logging
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────
#  Producer Kafka
# ──────────────────────────────────────────────

def create_producer():
    """Crée et retourne un KafkaProducer confluent."""
    try:
        from confluent_kafka import Producer
        producer = Producer(PRODUCER_CONFIG)
        logger.info("✅ Kafka Producer connecté à " + PRODUCER_CONFIG["bootstrap.servers"])
        return producer
    except ImportError:
        logger.error("❌ confluent-kafka non installé. Lancez : pip install confluent-kafka")
        sys.exit(1)
    except Exception as e:
        logger.error(f"❌ Impossible de se connecter à Kafka : {e}")
        logger.info("💡 Astuce : assurez-vous que docker-compose est lancé (docker-compose up -d)")
        sys.exit(1)


def delivery_report(err, msg):
    """Callback appelé après envoi de chaque message."""
    if err:
        logger.error(f"❌ Échec envoi : {err}")
    else:
        logger.debug(f"✔ Message → topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")


def send_records(producer, records: List[Dict], source_file: str = ""):
    producer.poll(2)
    sent = 0
    errors = 0

    for record in records:
        topic = detect_topic(record)
        key = record.get("timestamp") or record.get("time") or source_file or "otn"
        key = str(key).encode("utf-8")

        # Retry jusqu'à ce que le buffer soit libre
        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=key,
                    value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
                    partition=abs(hash(key)) % 4,
                    callback=delivery_report
                )
                sent += 1
                break  # succès → message suivant

            except BufferError:
                logger.warning("⚠️  Buffer plein, flush en cours...")
                producer.poll(0.5)  # libère le buffer

        if sent % 500 == 0:
            producer.poll(0)

    producer.flush()
    logger.info(f"📤 Envoyés : {sent} messages | Erreurs : {errors}")
    return sent


# ──────────────────────────────────────────────
#  Traitement d'un fichier
# ──────────────────────────────────────────────

def process_file(producer, filepath: str):
    """Parse un fichier et envoie ses KPIs dans Kafka."""
    filepath = os.path.abspath(filepath)

    if not os.path.exists(filepath):
        logger.error(f"❌ Fichier introuvable : {filepath}")
        return

    ext = Path(filepath).suffix.lower()
    if ext not in SUPPORTED_FORMATS:
        logger.warning(f"⚠️  Format ignoré : {ext} — {filepath}")
        return

    logger.info(f"\n{'='*55}")
    logger.info(f"🗂  Traitement : {os.path.basename(filepath)}")
    logger.info(f"{'='*55}")

    # 1. Parse
    records = parse_file(filepath)
    if not records:
        logger.warning("⚠️  Aucun enregistrement trouvé dans ce fichier.")
        return

    # 2. Résumé du routage
    log_routing_summary(records)

    # 3. Envoi Kafka
    sent = send_records(producer, records, source_file=os.path.basename(filepath))

    # 4. Archive : déplace le fichier dans un dossier processed/
    _archive_file(filepath)

    return sent


def _archive_file(filepath: str):
    """Déplace le fichier traité dans data/processed/"""
    processed_dir = os.path.join(os.path.dirname(os.path.dirname(filepath)), "processed")
    os.makedirs(processed_dir, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = os.path.basename(filepath)
    dest = os.path.join(processed_dir, f"{timestamp}_{filename}")

    os.rename(filepath, dest)
    logger.info(f"📦 Archivé → {dest}")


# ──────────────────────────────────────────────
#  Mode Watcher (surveille le dossier)
# ──────────────────────────────────────────────

def watch_folder(producer, folder: str, interval: int = 10):
    """
    Surveille un dossier toutes les `interval` secondes.
    Traite automatiquement tout nouveau fichier KPI.
    """
    os.makedirs(folder, exist_ok=True)
    logger.info(f"\n👁  Surveillance du dossier : {os.path.abspath(folder)}")
    logger.info(f"⏱  Intervalle : {interval}s | Formats : {SUPPORTED_FORMATS}")
    logger.info("   Déposez vos fichiers KPI dans ce dossier...\n")

    processed = set()

    while True:
        try:
            files = [
                os.path.join(folder, f)
                for f in os.listdir(folder)
                if os.path.isfile(os.path.join(folder, f))
                and Path(f).suffix.lower() in SUPPORTED_FORMATS
                and f not in processed
            ]

            for filepath in files:
                process_file(producer, filepath)
                processed.add(os.path.basename(filepath))

            time.sleep(interval)

        except KeyboardInterrupt:
            logger.info("\n🛑 Arrêt du watcher.")
            break


# ──────────────────────────────────────────────
#  Point d'entrée
# ──────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="OTN KPI Kafka Producer — PFE Big Data"
    )
    parser.add_argument(
        "--file", "-f",
        help="Chemin vers un fichier KPI spécifique (CSV, Excel, XML, JSON, TXT)"
    )
    parser.add_argument(
        "--folder",
        default=WATCH_FOLDER,
        help=f"Dossier à surveiller (défaut: {WATCH_FOLDER})"
    )
    parser.add_argument(
        "--interval", "-i",
        type=int, default=10,
        help="Intervalle de surveillance en secondes (défaut: 10)"
    )
    args = parser.parse_args()

    # Connexion Kafka
    producer = create_producer()

    if args.file:
        # Mode fichier unique
        process_file(producer, args.file)
    else:
        # Mode watcher
        watch_folder(producer, args.folder, args.interval)


if __name__ == "__main__":
    main()
