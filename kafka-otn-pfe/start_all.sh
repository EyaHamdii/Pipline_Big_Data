#!/bin/bash
# setup_airflow.sh
# ─────────────────────────────────────────────
# Script de démarrage complet du projet OTN KPI
# Lance Kafka + Airflow en une seule commande
# ─────────────────────────────────────────────

echo "🚀 Démarrage du pipeline OTN KPI..."

# 1. Créer les dossiers requis par Airflow
mkdir -p dags logs plugins

# 2. Copier le DAG dans le dossier dags/
cp dags/otn_kpi_pipeline.py dags/ 2>/dev/null || true

# 3. Créer le backup CSV si pas encore fait
if [ ! -f "data/ALL_5G_backup.csv" ]; then
    CSV=$(find data/input -name "*.csv" 2>/dev/null | head -1)
    if [ -n "$CSV" ]; then
        cp "$CSV" "data/ALL_5G_backup.csv"
        echo "✅ Backup CSV créé : data/ALL_5G_backup.csv"
    else
        echo "⚠️  Aucun fichier CSV trouvé dans data/input/"
        echo "   Placez votre fichier CSV dans data/input/ avant de continuer"
    fi
fi

# 4. Lancer tous les services
echo "🐳 Lancement des containers Docker..."
docker-compose up -d

# 5. Attendre qu'Airflow soit prêt
echo "⏳ Attente du démarrage d'Airflow (60s)..."
sleep 60

echo ""
echo "═══════════════════════════════════════════"
echo "✅ Pipeline OTN KPI démarré !"
echo ""
echo "📊 Kafka UI    : http://localhost:8080"
echo "🌀 Airflow UI  : http://localhost:8081"
echo "   Login       : admin / admin"
echo ""
echo "Pour lancer le pipeline manuellement :"
echo "  → Ouvrir http://localhost:8081"
echo "  → Cliquer sur 'otn_kpi_pipeline'"
echo "  → Cliquer sur le bouton ▶ (Trigger DAG)"
echo "═══════════════════════════════════════════"