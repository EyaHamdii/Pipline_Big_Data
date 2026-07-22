# ============================================================
#  Configuration Spark Profiling — Projet PFE OTN
# ============================================================

# ------ Source des données ------
# Option 1 : Lire depuis un fichier CSV
CSV_FILE_PATH = "../data/input/ALL_5G_important_kpi_Query_Result.csv"

# Option 2 : Lire depuis Kafka (décommenter si besoin)
KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"  # Adresse du broker Kafka (29092 pour accès local depuis l’hôte)
KAFKA_TOPIC = "service.kpi"

# ------ Seuils de décision ------
MISSING_THRESHOLD_DROP   = 60    # % valeurs manquantes → suggérer suppression colonne
MISSING_THRESHOLD_IMPUTE = 30    # % valeurs manquantes → suggérer imputation
CORRELATION_THRESHOLD    = 0.90  # corrélation → colonnes quasi-dupliquées
LOW_VARIANCE_THRESHOLD   = 1     # nb valeurs uniques → colonne à faible variabilité
IQR_MULTIPLIER           = 1.5   # multiplicateur IQR pour détection outliers

# ------ Rapport ------
REPORT_OUTPUT_PATH = "./reports/profiling_report.html"
SAMPLE_SIZE        = 5           # nb lignes affichées en aperçu

# ------ Spark ------
SPARK_APP_NAME    = "OTN-KPI-Profiling"
SPARK_MASTER      = "local[*]"   # local[*] = utilise tous les CPU disponibles
