"""
spark/profiling/data_profiler.py
---------------------------------
Moteur de profiling automatique PySpark
Analyse n'importe quel fichier et génère un diagnostic complet.

Détections :
  1. Aperçu général (dimensions, types, échantillon)
  2. Colonnes dupliquées par nom
  3. Colonnes dupliquées par contenu (corrélation >= seuil)
  4. Valeurs manquantes par colonne + décision suggérée
  5. Doublons (lignes entières identiques)
  6. Statistiques descriptives (min, max, mean, std, quartiles)
  7. Valeurs aberrantes (méthode IQR) par colonne numérique
  8. Cardinalité (colonnes à faible variabilité)
  9. Matrice de corrélation (colonnes numériques)
"""

import sys
import os
import re
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    NumericType, StringType, DoubleType, IntegerType, LongType, FloatType
)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
import pandas as pd
import numpy as np
import logging

from config_spark import (
    MISSING_THRESHOLD_DROP, MISSING_THRESHOLD_IMPUTE,
    CORRELATION_THRESHOLD, LOW_VARIANCE_THRESHOLD,
    IQR_MULTIPLIER, SAMPLE_SIZE
)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════
#  SESSION SPARK
# ══════════════════════════════════════════════════════════════

def create_spark_session(app_name: str = "OTN-Profiling",
                        master: str = "local[*]") -> SparkSession:
    spark = (SparkSession.builder
            .appName(app_name)
            .master(master)
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"✅ SparkSession créée — version {spark.version}")
    return spark


# ══════════════════════════════════════════════════════════════
#  UTILITAIRE : nettoyage des noms de colonnes
# ══════════════════════════════════════════════════════════════

def _clean_column_names(columns):
    """
    Nettoie les noms de colonnes en remplaçant les caractères spéciaux
    (points, parenthèses, /, %, espaces...) par des underscores.
    Gère aussi les doublons après nettoyage.
    """
    seen = {}
    new_cols = []
    for col in columns:
        new = re.sub(r'[^a-zA-Z0-9_]', '_', col).strip('_')
        if not new:
            new = "col"
        if new in seen:
            seen[new] += 1
            new = f"{new}_{seen[new]}"
        else:
            seen[new] = 0
        new_cols.append(new)
    return new_cols


# ══════════════════════════════════════════════════════════════
#  CHARGEMENT
# ══════════════════════════════════════════════════════════════

def load_file(spark: SparkSession, filepath: str) -> tuple:
    ext = os.path.splitext(filepath)[1].lower()

    if ext == ".csv":
        # Lire juste le header pour détecter les doublons avant renommage
        header_df = pd.read_csv(filepath, nrows=0, encoding='utf-8-sig')
        original_cols = header_df.columns.tolist()  # noms AVANT nettoyage

        df_raw = (spark.read
                .option("header", "true")
                .option("inferSchema", "true")
                .option("escape", '"')
                .option("mode", "PERMISSIVE")
                .csv(filepath))

        new_cols = _clean_column_names(df_raw.columns)
        df = df_raw.toDF(*new_cols)

    elif ext in (".xlsx", ".xls"):
        pdf = pd.read_excel(filepath, nrows=0)
        original_cols = pdf.columns.tolist()
        pdf_full = pd.read_excel(filepath)
        new_cols = _clean_column_names(pdf_full.columns.tolist())
        pdf_full.columns = new_cols
        df = spark.createDataFrame(pdf_full)
    else:
        original_cols = []
        df = spark.read.option("multiLine", "true").json(filepath) \
            if filepath.endswith(".json") else spark.read.parquet(filepath)

    logger.info(f"📂 Fichier chargé : {os.path.basename(filepath)}")
    logger.info(f"   Dimensions : {df.count()} lignes × {len(df.columns)} colonnes")
    return df, original_cols


# ══════════════════════════════════════════════════════════════
#  1. APERÇU GÉNÉRAL
# ══════════════════════════════════════════════════════════════

def get_overview(df: DataFrame, filepath: str) -> dict:
    """Dimensions, types, échantillon."""
    n_rows = df.count()
    n_cols = len(df.columns)

    num_cols = [f.name for f in df.schema.fields
                if isinstance(f.dataType, (NumericType, DoubleType,
                                        IntegerType, LongType, FloatType))]
    cat_cols = [f.name for f in df.schema.fields
                if isinstance(f.dataType, StringType)]
    other_cols = [c for c in df.columns if c not in num_cols + cat_cols]

    sample = df.limit(SAMPLE_SIZE).toPandas()
    schema_info = [(f.name, str(f.dataType)) for f in df.schema.fields]

    logger.info(f"   Colonnes numériques : {len(num_cols)}")
    logger.info(f"   Colonnes catégorielles : {len(cat_cols)}")

    return {
        "filepath":   filepath,
        "filename":   os.path.basename(filepath),
        "n_rows":     n_rows,
        "n_cols":     n_cols,
        "num_cols":   num_cols,
        "cat_cols":   cat_cols,
        "other_cols": other_cols,
        "schema":     schema_info,
        "sample":     sample,
    }


# ══════════════════════════════════════════════════════════════
#  2. COLONNES DUPLIQUÉES PAR NOM
# ══════════════════════════════════════════════════════════════

def detect_duplicate_column_names(original_cols: list) -> list:
    """Détecte les doublons — pandas renomme les dupes avec .1, .2 etc."""
    import re
    seen = {}
    duplicates = []
    for col in original_cols:
        # Retire le suffixe .1 .2 que pandas ajoute automatiquement
        base = re.sub(r'\.\d+$', '', col.strip())
        if base in seen:
            duplicates.append({
                "col_a":  seen[base],
                "col_b":  col,
                "reason": "Nom identique dans le fichier source (renommé par pandas)",
                "action": "Supprimer l'une des deux en Phase 2"
            })
        else:
            seen[base] = col

    logger.info(f"   Colonnes dupliquées par nom : {len(duplicates)}")
    return duplicates


# ══════════════════════════════════════════════════════════════
#  3. COLONNES DUPLIQUÉES PAR CONTENU (corrélation)
# ══════════════════════════════════════════════════════════════

def detect_duplicate_by_correlation(df: DataFrame, num_cols: list) -> list:
    """
    Détecte les paires de colonnes numériques fortement corrélées
    (corrélation >= CORRELATION_THRESHOLD).
    """
    if len(num_cols) < 2:
        return []

    assembler = VectorAssembler(
        inputCols=num_cols,
        outputCol="_features_",
        handleInvalid="skip"
    )
    df_vec = assembler.transform(df.select(num_cols)).select("_features_")
    corr_matrix = Correlation.corr(df_vec, "_features_").head()[0].toArray()

    duplicates = []
    n = len(num_cols)
    for i in range(n):
        for j in range(i + 1, n):
            corr_val = abs(corr_matrix[i][j])
            if corr_val >= CORRELATION_THRESHOLD:
                duplicates.append({
                    "col_a":       num_cols[i],
                    "col_b":       num_cols[j],
                    "correlation": round(float(corr_val), 4),
                    "reason":      f"Corrélation = {corr_val:.4f} >= {CORRELATION_THRESHOLD}",
                    "action":      "Supprimer l'une des deux en Phase 2"
                })

    logger.info(f"   Paires fortement corrélées : {len(duplicates)}")
    return duplicates


# ══════════════════════════════════════════════════════════════
#  4. VALEURS MANQUANTES
# ══════════════════════════════════════════════════════════════

def analyze_missing_values(df: DataFrame) -> list:
    """% valeurs manquantes par colonne + décision suggérée."""
    n_rows = df.count()
    num_col_names = [f.name for f in df.schema.fields
                    if isinstance(f.dataType, (NumericType, DoubleType,
                                                IntegerType, LongType, FloatType))]
    results = []

    for col in df.columns:
        try:
            if col in num_col_names:
                null_count = df.filter(
                    F.col(col).isNull() | F.isnan(F.col(col).cast("double"))
                ).count()
            else:
                null_count = df.filter(F.col(col).isNull()).count()

            pct = round(null_count / n_rows * 100, 2) if n_rows > 0 else 0

            if pct >= MISSING_THRESHOLD_DROP:
                decision = "Supprimer la colonne (trop de manquants)"
                priority = "HIGH"
            elif pct >= MISSING_THRESHOLD_IMPUTE:
                decision = "Imputer (médiane pour numérique, mode pour catégoriel)"
                priority = "MEDIUM"
            elif pct > 0:
                decision = "Supprimer les lignes OU imputer (peu de manquants)"
                priority = "LOW"
            else:
                decision = "Aucune valeur manquante"
                priority = "NONE"

            results.append({
                "column":     col,
                "null_count": null_count,
                "pct":        pct,
                "decision":   decision,
                "priority":   priority
            })
        except Exception as e:
            logger.warning(f"   Missing ignoré pour {col} : {e}")

    results.sort(key=lambda x: x["pct"], reverse=True)
    cols_with_missing = sum(1 for r in results if r["null_count"] > 0)
    logger.info(f"   Colonnes avec valeurs manquantes : {cols_with_missing}/{len(df.columns)}")
    return results


# ══════════════════════════════════════════════════════════════
#  5. DOUBLONS (lignes entières)
# ══════════════════════════════════════════════════════════════

def detect_duplicates(df: DataFrame) -> dict:
    """Compte les lignes entièrement dupliquées."""
    total = df.count()
    distinct = df.distinct().count()
    n_duplicates = total - distinct
    pct = round(n_duplicates / total * 100, 2) if total > 0 else 0

    logger.info(f"   Lignes dupliquées : {n_duplicates} ({pct}%)")
    return {
        "total":      total,
        "distinct":   distinct,
        "duplicates": n_duplicates,
        "pct":        pct,
        "action":     "Supprimer avec df.dropDuplicates() en Phase 2"
                    if n_duplicates > 0 else "Aucun doublon"
    }


# ══════════════════════════════════════════════════════════════
#  6. STATISTIQUES DESCRIPTIVES
# ══════════════════════════════════════════════════════════════

def compute_descriptive_stats(df: DataFrame, num_cols: list) -> pd.DataFrame:
    """Min, max, mean, std, Q1, médiane, Q3 pour toutes les colonnes numériques."""
    if not num_cols:
        return pd.DataFrame()

    stats_rows = []
    for col in num_cols:
        try:
            quantiles = df.approxQuantile(col, [0.25, 0.5, 0.75], 0.01)
            agg_result = df.select(
                F.min(col).alias("min"),
                F.max(col).alias("max"),
                F.mean(col).alias("mean"),
                F.stddev(col).alias("std"),
                F.count(col).alias("count_non_null")
            ).collect()[0]

            stats_rows.append({
                "Colonne":       col,
                "Count":         agg_result["count_non_null"],
                "Min":           round(float(agg_result["min"] or 0), 4),
                "Max":           round(float(agg_result["max"] or 0), 4),
                "Moyenne":       round(float(agg_result["mean"] or 0), 4),
                "Ecart-type":    round(float(agg_result["std"] or 0), 4),
                "Q1 (25%)":      round(float(quantiles[0]), 4) if quantiles else None,
                "Mediane (50%)": round(float(quantiles[1]), 4) if quantiles else None,
                "Q3 (75%)":      round(float(quantiles[2]), 4) if quantiles else None,
            })
        except Exception as e:
            logger.warning(f"   Stats ignorées pour {col} : {e}")

    logger.info(f"   Statistiques calculées pour {len(stats_rows)} colonnes numériques")
    return pd.DataFrame(stats_rows)


# ══════════════════════════════════════════════════════════════
#  7. VALEURS ABERRANTES (IQR)
# ══════════════════════════════════════════════════════════════

def detect_outliers_iqr(df: DataFrame, num_cols: list) -> list:
    """
    Méthode IQR :
      Borne inf = Q1 - 1.5 * IQR
      Borne sup = Q3 + 1.5 * IQR
    """
    results = []
    total = df.count()

    for col in num_cols:
        try:
            quantiles = df.approxQuantile(col, [0.25, 0.75], 0.01)
            if len(quantiles) < 2:
                continue

            q1, q3 = quantiles[0], quantiles[1]
            iqr = q3 - q1
            lower = q1 - IQR_MULTIPLIER * iqr
            upper = q3 + IQR_MULTIPLIER * iqr

            n_outliers = df.filter(
                (F.col(col) < lower) | (F.col(col) > upper)
            ).count()

            pct = round(n_outliers / total * 100, 2) if total > 0 else 0

            if n_outliers > 0:
                results.append({
                    "column":   col,
                    "q1":       round(q1, 4),
                    "q3":       round(q3, 4),
                    "iqr":      round(iqr, 4),
                    "lower":    round(lower, 4),
                    "upper":    round(upper, 4),
                    "outliers": n_outliers,
                    "pct":      pct,
                    "action":   "Traiter en Phase 2 (clip ou suppression)"
                })
        except Exception as e:
            logger.warning(f"   Outliers ignorés pour {col} : {e}")

    results.sort(key=lambda x: x["pct"], reverse=True)
    logger.info(f"   Colonnes avec outliers : {len(results)}/{len(num_cols)}")
    return results


# ══════════════════════════════════════════════════════════════
#  8. CARDINALITÉ (faible variabilité)
# ══════════════════════════════════════════════════════════════

def analyze_cardinality(df: DataFrame) -> list:
    """
    Détecte les colonnes à faible variabilité (quasi-constantes)
    et les colonnes à très haute cardinalité (identifiants).
    """
    n_rows = df.count()
    results = []

    for col in df.columns:
        try:
            n_unique = df.select(col).distinct().count()
            pct_unique = round(n_unique / n_rows * 100, 2) if n_rows > 0 else 0

            if n_unique <= LOW_VARIANCE_THRESHOLD:
                flag = "Quasi-constante - faible apport predictif"
                action = "Envisager suppression en Phase 2"
            elif pct_unique == 100:
                flag = "Identifiant unique (100% distinct)"
                action = "Probablement un ID - verifier si utile"
            elif pct_unique > 80:
                flag = "Haute cardinalite"
                action = "Verifier si identifiant ou donnee metier"
            else:
                flag = "Cardinalite normale"
                action = ""

            results.append({
                "column":     col,
                "n_unique":   n_unique,
                "pct_unique": pct_unique,
                "flag":       flag,
                "action":     action
            })
        except Exception as e:
            logger.warning(f"   Cardinalité ignorée pour {col} : {e}")

    results.sort(key=lambda x: x["n_unique"])
    return results


# ══════════════════════════════════════════════════════════════
#  9. MATRICE DE CORRÉLATION (pandas pour affichage)
# ══════════════════════════════════════════════════════════════

def compute_correlation_matrix(df: DataFrame, num_cols: list) -> pd.DataFrame:
    """Retourne la matrice de corrélation Pearson en pandas DataFrame."""
    if len(num_cols) < 2:
        return pd.DataFrame()

    sample_df = df.select(num_cols).dropna().limit(50000)
    pdf = sample_df.toPandas()
    corr_matrix = pdf.corr(method="pearson")
    logger.info(f"   Matrice de corrélation : {len(num_cols)}x{len(num_cols)}")
    return corr_matrix


# ══════════════════════════════════════════════════════════════
#  RUNNER PRINCIPAL
# ══════════════════════════════════════════════════════════════

def run_profiling(spark: SparkSession, filepath: str) -> dict:
    """Lance l'analyse complète et retourne un dictionnaire avec tous les résultats."""
    logger.info("\n" + "="*60)
    logger.info("DEMARRAGE DU PROFILING AUTOMATIQUE")
    logger.info("="*60)

    df, original_cols = load_file(spark, filepath)  # ← déstructure le tuple

    logger.info("\n1. Apercu general...")
    overview = get_overview(df, filepath)
    num_cols = overview["num_cols"]

    logger.info("\n2. Colonnes dupliquees par nom...")
    dup_names = detect_duplicate_column_names(original_cols)  # ← passe les originaux

    logger.info("\n3. Colonnes dupliquees par correlation...")
    dup_corr = detect_duplicate_by_correlation(df, num_cols)

    logger.info("\n4. Valeurs manquantes...")
    missing = analyze_missing_values(df)

    logger.info("\n5. Doublons (lignes)...")
    duplicates = detect_duplicates(df)

    logger.info("\n6. Statistiques descriptives...")
    stats = compute_descriptive_stats(df, num_cols)

    logger.info("\n7. Valeurs aberrantes (IQR)...")
    outliers = detect_outliers_iqr(df, num_cols)

    logger.info("\n8. Cardinalite...")
    cardinality = analyze_cardinality(df)

    logger.info("\n9. Matrice de correlation...")
    corr_matrix = compute_correlation_matrix(df, num_cols)

    logger.info("\nProfiling termine !")

    return {
        "overview":    overview,
        "dup_names":   dup_names,
        "dup_corr":    dup_corr,
        "missing":     missing,
        "duplicates":  duplicates,
        "stats":       stats,
        "outliers":    outliers,
        "cardinality": cardinality,
        "corr_matrix": corr_matrix,
    }
