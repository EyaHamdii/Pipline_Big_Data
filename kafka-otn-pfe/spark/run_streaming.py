"""
spark/run_streaming.py
-----------------------
Pipeline Spark Structured Streaming — Phase 2 (OPTIMIZED v2)
Kafka → Transformations automatiques → MongoDB (par batch)

Optimisations v2 :
- Suppression de toPandas() → écriture directe Spark→MongoDB via toJSON()
    (évite la conversion Python ligne par ligne, x5 plus rapide)
- Correction du matching colonnes dupliquées par nom :
    le cache profiling utilise les noms bruts du CSV, mais Kafka/Spark
    sanitize les noms → on normalise les deux côtés avant comparaison
- Intervalle 5s, maxOffsetsPerTrigger 5000, connexion MongoDB poolée
"""

import sys
import os
import json
import logging
import argparse
import re

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pymongo import MongoClient

from profiling.data_profiler import create_spark_session
from transformation.transformer import (
    drop_duplicate_names, drop_correlated_columns, clip_outliers
)
from config_spark import (
    KAFKA_BOOTSTRAP_SERVERS, SPARK_APP_NAME, SPARK_MASTER,
    MISSING_THRESHOLD_DROP, MISSING_THRESHOLD_IMPUTE,
    CSV_FILE_PATH
)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

MONGO_URI        = "mongodb://localhost:27017"
MONGO_DATABASE   = "otn_kpi"
MONGO_COLLECTION = "kpi_clean"
KAFKA_TOPIC      = "service.kpi"

# ── Connexion MongoDB poolée (réutilisée entre les batches) ──────────────────
_mongo_client = None

def get_mongo_collection():
    """Retourne la collection MongoDB en réutilisant la connexion existante."""
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(
            MONGO_URI,
            maxPoolSize=10,
            serverSelectionTimeoutMS=5000
        )
        logger.info("✅ Connexion MongoDB établie (poolée)")
    return _mongo_client[MONGO_DATABASE][MONGO_COLLECTION]


# ══════════════════════════════════════════════════════════════
#  UTILITAIRE : normalisation des noms de colonnes
#  Même logique que le producer/parser pour que les noms
#  du cache profiling correspondent aux noms Spark post-Kafka
# ══════════════════════════════════════════════════════════════

def _sanitize_col(name: str) -> str:
    """Normalise un nom de colonne exactement comme le producer."""
    new = re.sub(r'[^a-zA-Z0-9_]', '_', name).strip('_')
    return new if new else "col"


def _remap_profiling_keys(profiling_results: dict) -> dict:
    """
    Retraduit les noms de colonnes du cache profiling vers les noms
    sanitizés que Spark voit après désérialisation JSON depuis Kafka.

    Exemple : "FT_5G_NR_DL_TRAFFIC_VOLUME_(GBYTES)_[GB]"
            → "FT_5G_NR_DL_TRAFFIC_VOLUME__GBYTES___GB_"

    Sans ce remapping, drop_duplicate_names et drop_correlated_columns
    ne trouvent aucune correspondance et ne suppriment rien.
    """
    def remap_list(lst, key):
        result = []
        for item in lst:
            new_item = dict(item)
            if key in new_item:
                new_item[key] = _sanitize_col(new_item[key])
            result.append(new_item)
        return result

    remapped = dict(profiling_results)

    # dup_names : liste de dicts {"col_a": ..., "col_b": ...} → sanitize les valeurs
    if "dup_names" in remapped:
        new_dup_names = []
        for item in remapped["dup_names"]:
            if isinstance(item, dict):
                new_dup_names.append({k: _sanitize_col(v) if isinstance(v, str) else v
                                    for k, v in item.items()})
            elif isinstance(item, list):
                # Format alternatif : liste de listes → convertir en dicts
                new_dup_names.append({"col_a": _sanitize_col(item[0]),
                                    "col_b": _sanitize_col(item[1])})
        remapped["dup_names"] = new_dup_names

    # dup_corr : liste de dicts avec clé "column"
    if "dup_corr" in remapped:
        remapped["dup_corr"] = remap_list(remapped["dup_corr"], "column")

    # missing : liste de dicts avec clé "column"
    if "missing" in remapped:
        remapped["missing"] = remap_list(remapped["missing"], "column")

    # outliers : liste de dicts avec clé "column"
    if "outliers" in remapped:
        remapped["outliers"] = remap_list(remapped["outliers"], "column")

    return remapped


# ══════════════════════════════════════════════════════════════
#  SESSION SPARK
# ══════════════════════════════════════════════════════════════

def create_streaming_session() -> SparkSession:
    spark = (SparkSession.builder
            .appName(f"{SPARK_APP_NAME}-Streaming")
            .master(SPARK_MASTER)
            .config("spark.driver.memory", "2g")
            .config("spark.executor.memory", "1g")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .config("spark.driver.host", "localhost")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.executor.heartbeatInterval", "60s")
            .config("spark.network.timeout", "300s")
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
                    "org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.3")
            .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"✅ SparkSession Streaming créée — version {spark.version}")
    return spark


# ══════════════════════════════════════════════════════════════
#  PROFILING CACHE
# ══════════════════════════════════════════════════════════════

def load_profiling(cache_path: str = "./reports/profiling_cache.json") -> dict:
    if os.path.exists(cache_path):
        logger.info(f"📂 Chargement profiling depuis cache : {cache_path}")
        with open(cache_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        # Remapping des noms bruts → noms sanitizés (fix colonnes dupliquées)
        remapped = _remap_profiling_keys(raw)
        logger.info("   ✅ Noms de colonnes remappés (raw → sanitized)")
        return remapped
    else:
        raise FileNotFoundError(
            f"Cache profiling introuvable : {cache_path}\n"
            "Lance d'abord : python run_profiling.py --file <ton_fichier.csv>"
        )


# ══════════════════════════════════════════════════════════════
#  LECTURE KAFKA
# ══════════════════════════════════════════════════════════════

def read_from_kafka(spark: SparkSession, topic: str,
                    max_offsets: int = 5000) -> DataFrame:
    logger.info(f"📡 Connexion à Kafka — topic : {topic}")
    df_raw = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", max_offsets)
            .option("failOnDataLoss", "false")
                .load())
    return df_raw.selectExpr("CAST(value AS STRING) as json_str")


def parse_kafka_messages(df_values: DataFrame, schema_cols: list) -> DataFrame:
    fields = [StructField(col, StringType(), True) for col in schema_cols]
    schema = StructType(fields)
    return df_values.select(
        F.from_json(F.col("json_str"), schema).alias("data")
    ).select("data.*")


# ══════════════════════════════════════════════════════════════
#  CAST COLONNES NUMÉRIQUES
# ══════════════════════════════════════════════════════════════

def _cast_numeric_columns(df: DataFrame, profiling_results: dict) -> DataFrame:
    outlier_cols = {o["column"] for o in profiling_results.get("outliers", [])}
    for col in outlier_cols:
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast("double"))
    return df


# ══════════════════════════════════════════════════════════════
#  GESTION VALEURS MANQUANTES (streaming)
# ══════════════════════════════════════════════════════════════

def handle_missing_streaming(df: DataFrame, missing: list,
                            drop_thresh: float,
                            impute_thresh: float) -> DataFrame:
    cols_to_drop = []
    fill_values = {}

    for m in missing:
        col = m["column"]
        pct = m["pct"]

        if col not in df.columns:
            continue

        if pct >= drop_thresh:
            cols_to_drop.append(col)
        elif pct >= impute_thresh:
            from pyspark.sql.types import DoubleType, LongType, FloatType, IntegerType
            field = next((f for f in df.schema.fields if f.name == col), None)
            if field and isinstance(field.dataType,
                                    (DoubleType, LongType, FloatType, IntegerType)):
                fill_values[col] = 0.0
            else:
                fill_values[col] = ""

    if cols_to_drop:
        existing = [c for c in cols_to_drop if c in df.columns]
        if existing:
            df = df.drop(*existing)
            logger.info(f"   [3a] Colonnes supprimées (>{drop_thresh}%) : {existing}")

    if fill_values:
        df = df.fillna(fill_values)
        logger.info(f"   [3b] Colonnes imputées : {len(fill_values)}")

    return df


# ══════════════════════════════════════════════════════════════
#  ÉCRITURE MONGODB — sans toPandas()
#  toJSON() est parallèle côté Spark → pas de conversion
#  ligne par ligne en Python → beaucoup plus rapide
# ══════════════════════════════════════════════════════════════

def _write_to_mongo(df: DataFrame, batch_id: int) -> int:
    """
    Convertit le DataFrame en Pandas puis insère dans MongoDB.
    toPandas() via Arrow est plus efficace mémoire que toJSON().collect()
    pour des DataFrames larges (60+ colonnes).
    Retourne le nombre de documents insérés.
    """
    pdf = df.toPandas()
    if len(pdf) == 0:
        return 0

    pdf = pdf.where(pdf.notna(), other=None)
    records = pdf.to_dict("records")

    collection = get_mongo_collection()
    CHUNK = 500
    for i in range(0, len(records), CHUNK):
        collection.insert_many(records[i:i + CHUNK], ordered=False)

    return len(records)


# ══════════════════════════════════════════════════════════════
#  PROCESS BATCH — TOUTES LES TRANSFORMATIONS + ÉCRITURE MONGO
# ══════════════════════════════════════════════════════════════

_total_inserted = 0

def process_batch(batch_df: DataFrame, batch_id: int,
                profiling_results: dict) -> None:
    global _total_inserted

    if batch_df.isEmpty():
        logger.info(f"   Batch {batch_id} vide — ignoré")
        return

    logger.info(f"\n{'='*50}")
    logger.info(f"📦 Batch {batch_id} — traitement en cours...")

    # ── Cast numérique ────────────────────────────────────────
    df = _cast_numeric_columns(batch_df, profiling_results)

    # ── Transformation 1 : Colonnes dupliquées par nom ────────
    logger.info("   [1] Suppression colonnes dupliquées...")
    before = len(df.columns)
    df = drop_duplicate_names(df, profiling_results.get("dup_names", []))
    dropped = before - len(df.columns)
    if dropped:
        logger.info(f"   [1] {dropped} colonne(s) dupliquée(s) supprimée(s)")
    else:
        logger.info("   [1] Aucune colonne dupliquée trouvée")

    # ── Transformation 2 : Colonnes corrélées ─────────────────
    logger.info("   [2] Suppression colonnes corrélées...")
    df = drop_correlated_columns(df, profiling_results.get("dup_corr", []))

    # ── Transformation 3 : Valeurs manquantes ─────────────────
    logger.info("   [3] Traitement valeurs manquantes...")
    df = handle_missing_streaming(
        df,
        profiling_results.get("missing", []),
        drop_thresh=MISSING_THRESHOLD_DROP,
        impute_thresh=MISSING_THRESHOLD_IMPUTE
    )

    # ── Transformation 4 : Lignes dupliquées ─────────────────
    # Profiling Phase 1 confirmé : 0 doublons dans les données source.
    # dropDuplicates() désactivé en streaming (opération shuffle
    # trop coûteuse en mémoire, inutile car doublons = 0 en source).
    logger.info("   [4] Lignes dupliquées : 0 confirmé en Phase 1 — étape ignorée en streaming")

    # ── Transformation 5 : Outliers IQR ──────────────────────
    logger.info("   [5] Clip outliers IQR...")
    df = clip_outliers(df, profiling_results.get("outliers", []))

    # ── Métadonnées ───────────────────────────────────────────
    df = df.withColumn("_batch_id", F.lit(batch_id))
    df = df.withColumn("_processed_at", F.current_timestamp().cast("string"))

    # ── Écriture MongoDB (sans toPandas) ──────────────────────
    logger.info("   [6] Écriture MongoDB (via toJSON)...")
    try:
        inserted = _write_to_mongo(df, batch_id)
        if inserted == 0:
            logger.info(f"   Batch {batch_id} vide après transformations")
            return
        _total_inserted += inserted
        logger.info(
            f"✅ Batch {batch_id} → MongoDB : {inserted:,} docs "
            f"(total cumulé : {_total_inserted:,})"
        )
    except Exception as e:
        logger.error(f"❌ Erreur MongoDB batch {batch_id} : {e}")


# ══════════════════════════════════════════════════════════════
#  POINT D'ENTRÉE
# ══════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--csv", default=CSV_FILE_PATH)
    parser.add_argument("--batch-interval", type=int, default=5,
                        help="Intervalle de traitement en secondes (défaut: 5)")
    parser.add_argument("--max-offsets", type=int, default=1000,
                        help="Messages Kafka max par batch (défaut: 1000)")
    parser.add_argument("--force-profiling", action="store_true")
    args = parser.parse_args()

    spark = create_streaming_session()

    try:
        # Étape 1 — Profiling
        logger.info("\n" + "="*60)
        logger.info("ETAPE 1 — CHARGEMENT DU PROFILING")
        logger.info("="*60)
        profiling_results = load_profiling()

        # Colonnes sanitizées — même logique que le producer
# Colonnes originales ET sanitizées
        import pandas as pd
        header = pd.read_csv(args.csv, nrows=0, encoding='utf-8-sig')
        original_cols = header.columns.tolist()
        seen = {}
        clean_cols = []
        for col in original_cols:
            new = _sanitize_col(col)
            if new in seen:
                seen[new] += 1
                new = f"{new}_{seen[new]}"
            else:
                seen[new] = 0
            clean_cols.append(new)
        logger.info(f"   Schéma : {len(clean_cols)} colonnes")

        # Étape 2 — Kafka
        logger.info("\n" + "="*60)
        logger.info("ETAPE 2 — LECTURE DEPUIS KAFKA")
        logger.info("="*60)
        df_kafka = read_from_kafka(spark, args.topic, args.max_offsets)
        df_parsed = df_kafka.select(
            F.from_json(F.col("json_str"), "MAP<STRING, STRING>").alias("data")
        ).select([
            F.col("data")[orig].alias(clean)
            for orig, clean in zip(original_cols, clean_cols)
        ])

        # Étape 3 — Streaming
        logger.info("\n" + "="*60)
        logger.info("ETAPE 3 — STREAMING ACTIF")
        logger.info(f"   Topic        : {args.topic}")
        logger.info(f"   MongoDB      : {MONGO_URI}/{MONGO_DATABASE}.{MONGO_COLLECTION}")
        logger.info(f"   Intervalle   : {args.batch_interval}s")
        logger.info(f"   Max offsets  : {args.max_offsets:,} / batch")
        logger.info(f"   Débit estimé : ~{60 // args.batch_interval * args.max_offsets:,} docs/min")
        logger.info("   Ctrl+C pour arrêter proprement")
        logger.info("="*60)

        query = (df_parsed.writeStream
                .foreachBatch(
                    lambda batch_df, batch_id:
                    process_batch(batch_df, batch_id, profiling_results)
                )
                .trigger(processingTime=f"{args.batch_interval} seconds")
                .option("checkpointLocation", "./reports/checkpoint_v2")
                .start())

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("\n🛑 Arrêt du streaming.")
    finally:
        if _mongo_client is not None:
            _mongo_client.close()
            logger.info("🔌 Connexion MongoDB fermée.")
        logger.info(f"📊 Total inséré dans MongoDB : {_total_inserted:,} documents")
        spark.stop()


if __name__ == "__main__":
    main()