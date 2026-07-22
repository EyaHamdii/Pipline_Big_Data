"""
spark/run_profiling.py
-----------------------
Point d'entrée — lance le profiling complet et génère le rapport HTML.

Usage :
  python run_profiling.py                                  → fichier par défaut (config)
  python run_profiling.py --file mon_fichier.csv           → fichier spécifique
  python run_profiling.py --kafka service.kpi              → depuis Kafka
"""

import sys
import os
import argparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config_spark import (
    CSV_FILE_PATH, REPORT_OUTPUT_PATH,
    SPARK_APP_NAME, SPARK_MASTER
)
from profiling.data_profiler import create_spark_session, run_profiling
from profiling.report_generator import generate_html_report


def main():
    parser = argparse.ArgumentParser(description="OTN KPI Data Profiler — PFE Big Data")
    parser.add_argument("--file", "-f", default=CSV_FILE_PATH,
                        help="Chemin vers le fichier à analyser")
    parser.add_argument("--output", "-o", default=REPORT_OUTPUT_PATH,
                        help="Chemin du rapport HTML de sortie")
    args = parser.parse_args()

    # Créer session Spark
    spark = create_spark_session(SPARK_APP_NAME, SPARK_MASTER)

    try:
        # Lancer le profiling
        results = run_profiling(spark, args.file)

        # Générer le rapport HTML
        report_path = generate_html_report(results, args.output)

        # Résumé console
        print("\n" + "="*60)
        print("📊 RÉSUMÉ DU PROFILING")
        print("="*60)
        ov = results["overview"]
        print(f"  Fichier    : {ov['filename']}")
        print(f"  Dimensions : {ov['n_rows']:,} lignes × {ov['n_cols']} colonnes")
        print(f"  Num cols   : {len(ov['num_cols'])}  |  Cat cols : {len(ov['cat_cols'])}")
        print(f"  Doublons de noms   : {len(results['dup_names'])}")
        print(f"  Paires corrélées   : {len(results['dup_corr'])}")
        print(f"  Cols avec manquants: {sum(1 for m in results['missing'] if m['null_count'] > 0)}")
        print(f"  Lignes dupliquées  : {results['duplicates']['duplicates']:,}")
        print(f"  Cols avec outliers : {len(results['outliers'])}")
        print(f"\n📄 Rapport disponible : {os.path.abspath(report_path)}")
        print("="*60)
        print("\n➡️  Prochaine étape : Phase 2 — Transformations basées sur ce rapport")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
