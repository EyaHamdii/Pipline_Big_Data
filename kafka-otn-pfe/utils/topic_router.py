"""
utils/topic_router.py
---------------------
Détermine automatiquement le topic Kafka selon les colonnes du KPI.
"""

import logging
from config.settings import KPI_TOPIC_MAPPING, TOPICS
from typing import List, Dict

logger = logging.getLogger(__name__)


def detect_topic(record: dict) -> str:
    """
    Analyse les clés du record pour choisir le bon topic Kafka.
    Retourne le nom du topic (string).
    """
    # Convertit les clés en minuscules pour comparaison
    keys_lower = " ".join(record.keys()).lower()

    scores = {category: 0 for category in KPI_TOPIC_MAPPING}

    for category, keywords in KPI_TOPIC_MAPPING.items():
        for kw in keywords:
            if kw in keys_lower:
                scores[category] += 1

    best = max(scores, key=scores.get)

    if scores[best] == 0:
        # Aucun mot-clé trouvé → topic raw
        logger.debug(f"Aucun topic détecté → otn.raw.data")
        return TOPICS["raw"]

    topic = TOPICS[best]
    logger.debug(f"Topic détecté : {topic} (score: {scores})")
    return topic


def log_routing_summary(records: List[Dict]) -> dict:
    """Affiche un résumé du routage pour tous les records."""
    summary = {}
    for r in records:
        topic = detect_topic(r)
        summary[topic] = summary.get(topic, 0) + 1

    logger.info("📊 Résumé du routage :")
    for topic, count in summary.items():
        logger.info(f"   → {topic} : {count} messages")

    return summary
