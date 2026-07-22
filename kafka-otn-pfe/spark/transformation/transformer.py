"""
spark/transformation/transformer.py
-------------------------------------
Moteur de transformation automatique — Phase 2
Lit les résultats du profiling et applique les transformations sur le DataFrame Spark.

Transformations appliquées automatiquement :
  1. Suppression colonnes dupliquées par nom
  2. Suppression colonnes fortement corrélées
  3. Gestion valeurs manquantes (drop ou impute selon seuil)
  4. Suppression lignes dupliquées
  5. Traitement outliers IQR (clip)
  6. Nettoyage noms de colonnes
"""

import logging
import re
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    NumericType, DoubleType, IntegerType, LongType, FloatType, StringType
)

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════
#  UTILITAIRE
# ══════════════════════════════════════════════════════════════

def _get_num_cols(df: DataFrame) -> list:
    return [f.name for f in df.schema.fields
            if isinstance(f.dataType, (NumericType, DoubleType,
                                    IntegerType, LongType, FloatType))]

def _get_cat_cols(df: DataFrame) -> list:
    return [f.name for f in df.schema.fields
            if isinstance(f.dataType, StringType)]


# ══════════════════════════════════════════════════════════════
#  1. COLONNES DUPLIQUÉES PAR NOM
# ══════════════════════════════════════════════════════════════

def drop_duplicate_names(df: DataFrame, dup_names: list) -> DataFrame:
    """
    Supprime la colonne B de chaque paire dupliquée.
    La colonne A (originale) est conservée.
    """
    cols_to_drop = [d["col_b"] for d in dup_names if d["col_b"] in df.columns]
    if cols_to_drop:
        df = df.drop(*cols_to_drop)
        logger.info(f"   [1] Colonnes dupliquées par nom supprimées : {cols_to_drop}")
    else:
        logger.info("   [1] Aucune colonne dupliquée par nom à supprimer")
    return df


# ══════════════════════════════════════════════════════════════
#  2. COLONNES FORTEMENT CORRÉLÉES
# ══════════════════════════════════════════════════════════════

def drop_correlated_columns(df: DataFrame, dup_corr: list) -> DataFrame:
    """
    Pour chaque paire fortement corrélée, supprime la colonne B.
    Conserve col_a (généralement la première / plus significative).
    """
    already_dropped = set()
    cols_to_drop = []

    for pair in dup_corr:
        col_b = pair["col_b"]
        if col_b not in already_dropped and col_b in df.columns:
            cols_to_drop.append(col_b)
            already_dropped.add(col_b)

    if cols_to_drop:
        df = df.drop(*cols_to_drop)
        logger.info(f"   [2] Colonnes corrélées supprimées : {len(cols_to_drop)} colonnes")
        for c in cols_to_drop:
            logger.info(f"       → {c}")
    else:
        logger.info("   [2] Aucune colonne corrélée à supprimer")
    return df


# ══════════════════════════════════════════════════════════════
#  3. VALEURS MANQUANTES
# ══════════════════════════════════════════════════════════════

def handle_missing_values(df: DataFrame, missing: list,
                        drop_thresh: float, impute_thresh: float) -> DataFrame:
    """
    Applique la stratégie de traitement des valeurs manquantes selon le seuil :
      - pct >= drop_thresh   → supprimer la colonne
      - pct >= impute_thresh → imputer (médiane ou mode)
      - pct > 0             → supprimer les lignes concernées
    """
    num_cols = _get_num_cols(df)
    cat_cols = _get_cat_cols(df)

    cols_to_drop = []
    cols_to_impute_num = []
    cols_to_impute_cat = []
    cols_to_droprows = []

    for m in missing:
        col = m["column"]
        pct = m["pct"]

        if col not in df.columns:
            continue

        if pct >= drop_thresh:
            cols_to_drop.append(col)
        elif pct >= impute_thresh:
            if col in num_cols:
                cols_to_impute_num.append(col)
            else:
                cols_to_impute_cat.append(col)
        elif pct > 0:
            cols_to_droprows.append(col)

    # Suppression colonnes avec trop de manquants
    if cols_to_drop:
        df = df.drop(*cols_to_drop)
        logger.info(f"   [3a] Colonnes supprimées (>{drop_thresh}% manquants) : {cols_to_drop}")

    # Imputation numérique par médiane
    for col in cols_to_impute_num:
        if col not in df.columns:
            continue
        try:
            median_val = df.approxQuantile(col, [0.5], 0.01)[0]
            df = df.fillna({col: median_val})
            logger.info(f"   [3b] Imputé (médiane={median_val:.4f}) : {col}")
        except Exception as e:
            logger.warning(f"   [3b] Imputation échouée pour {col} : {e}")

    # Imputation catégorielle par mode
    for col in cols_to_impute_cat:
        if col not in df.columns:
            continue
        try:
            mode_row = (df.groupBy(col)
                          .count()
                          .orderBy(F.desc("count"))
                          .first())
            if mode_row:
                mode_val = mode_row[0]
                df = df.fillna({col: mode_val})
                logger.info(f"   [3c] Imputé (mode='{mode_val}') : {col}")
        except Exception as e:
            logger.warning(f"   [3c] Imputation mode échouée pour {col} : {e}")

    # Suppression lignes avec peu de manquants
    if cols_to_droprows:
        before = df.count()
        df = df.dropna(subset=cols_to_droprows)
        after = df.count()
        logger.info(f"   [3d] Lignes supprimées pour manquants : {before - after}")

    return df


# ══════════════════════════════════════════════════════════════
#  4. LIGNES DUPLIQUÉES
# ══════════════════════════════════════════════════════════════

def drop_duplicate_rows(df: DataFrame, duplicates: dict) -> DataFrame:
    """Supprime les lignes entièrement dupliquées."""
    if duplicates["duplicates"] > 0:
        before = df.count()
        df = df.dropDuplicates()
        after = df.count()
        logger.info(f"   [4] Lignes dupliquées supprimées : {before - after}")
    else:
        logger.info("   [4] Aucune ligne dupliquée")
    return df


# ══════════════════════════════════════════════════════════════
#  5. VALEURS ABERRANTES (IQR — clip)
# ══════════════════════════════════════════════════════════════

def clip_outliers(df: DataFrame, outliers: list) -> DataFrame:
    """
    Clip les valeurs aberrantes dans les bornes IQR.
    Toutes les valeurs < lower → lower, > upper → upper.
    Aucune ligne n'est supprimée.
    """
    if not outliers:
        logger.info("   [5] Aucun outlier à traiter")
        return df

    for o in outliers:
        col = o["column"]
        lower = o["lower"]
        upper = o["upper"]

        if col not in df.columns:
            continue

        df = df.withColumn(
            col,
            F.when(F.col(col) < lower, lower)
             .when(F.col(col) > upper, upper)
             .otherwise(F.col(col))
        )

    logger.info(f"   [5] Outliers clippés sur {len(outliers)} colonnes")
    return df


# ══════════════════════════════════════════════════════════════
#  RUNNER PRINCIPAL
# ══════════════════════════════════════════════════════════════

def run_transformations(df: DataFrame, profiling_results: dict,
                        drop_thresh: float = 60.0,
                        impute_thresh: float = 30.0) -> DataFrame:
    """
    Applique toutes les transformations automatiquement
    basées sur les résultats du profiling.

    Args:
        df               : DataFrame Spark brut (depuis Kafka)
        profiling_results: dict retourné par run_profiling()
        drop_thresh      : % manquants pour supprimer une colonne
        impute_thresh    : % manquants pour imputer

    Returns:
        DataFrame propre et transformé
    """
    logger.info("\n" + "="*60)
    logger.info("DEMARRAGE DES TRANSFORMATIONS AUTOMATIQUES")
    logger.info("="*60)

    initial_cols = len(df.columns)
    initial_rows = df.count()
    logger.info(f"   Dimensions initiales : {initial_rows:,} × {initial_cols}")

    # 1. Colonnes dupliquées par nom
    logger.info("\n[1] Suppression colonnes dupliquées par nom...")
    df = drop_duplicate_names(df, profiling_results.get("dup_names", []))

    # 2. Colonnes fortement corrélées
    logger.info("\n[2] Suppression colonnes corrélées...")
    df = drop_correlated_columns(df, profiling_results.get("dup_corr", []))

    # 3. Valeurs manquantes
    logger.info("\n[3] Traitement valeurs manquantes...")
    df = handle_missing_values(
        df,
        profiling_results.get("missing", []),
        drop_thresh,
        impute_thresh
    )

    # 4. Lignes dupliquées
    logger.info("\n[4] Suppression lignes dupliquées...")
    df = drop_duplicate_rows(df, profiling_results.get("duplicates", {"duplicates": 0}))

    # 5. Outliers
    logger.info("\n[5] Traitement outliers (clip IQR)...")
    df = clip_outliers(df, profiling_results.get("outliers", []))

    final_cols = len(df.columns)
    final_rows = df.count()

    logger.info("\n" + "="*60)
    logger.info("TRANSFORMATIONS TERMINEES")
    logger.info(f"   Avant : {initial_rows:,} lignes × {initial_cols} colonnes")
    logger.info(f"   Après : {final_rows:,} lignes × {final_cols} colonnes")
    logger.info(f"   Colonnes supprimées : {initial_cols - final_cols}")
    logger.info(f"   Lignes supprimées   : {initial_rows - final_rows:,}")
    logger.info("="*60)

    return df
