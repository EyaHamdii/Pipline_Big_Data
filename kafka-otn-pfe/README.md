# 🚀 Pipeline Big Data OTN — Phase 1 : Ingestion Kafka
## Projet PFE — Méthodologie DataOps

---

## 📁 Structure du projet

```
kafka-otn-pfe/
├── docker-compose.yml          ← Kafka + ZooKeeper + Interface Web
├── requirements.txt            ← Dépendances Python
├── config/
│   └── settings.py             ← Configuration Kafka & topics
├── utils/
│   ├── file_parser.py          ← Parse CSV, Excel, XML, JSON, TXT
│   └── topic_router.py         ← Routing automatique vers le bon topic
├── producers/
│   └── file_producer.py        ← Producer principal (watcher + fichier)
└── data/
    └── input/                  ← 📥 Déposez vos fichiers KPI ici
        └── processed/          ← Fichiers traités (archivés automatiquement)
```

---

## ⚙️ Installation

### Prérequis
- Python 3.10+
- Docker + Docker Compose

### 1. Installer les dépendances Python
```bash
pip install -r requirements.txt
```

### 2. Lancer le cluster Kafka
```bash
docker-compose up -d
```

Vérification :
```bash
docker-compose ps     # Les 3 services doivent être "Up"
```

Interface web Kafka : http://localhost:8080

---

## ▶️ Utilisation

### Mode fichier unique (recommandé pour tester)
```bash
python producers/file_producer.py --file data/input/sample_otn_kpi.csv
python producers/file_producer.py --file data/input/sample_alarms.json
```

### Mode watcher (production / simulation continue)
```bash
python producers/file_producer.py
# Déposez vos fichiers dans data/input/ → traitement automatique
```

### Options disponibles
```
--file    -f   Fichier spécifique à traiter
--folder       Dossier à surveiller (défaut: ./data/input)
--interval -i  Fréquence de vérification en secondes (défaut: 10)
```

---

## 📊 Topics Kafka créés automatiquement

| Topic               | Contenu                        | Partitions | Rétention |
|---------------------|--------------------------------|------------|-----------|
| `otn.kpi.optical`   | BER, OSNR, puissance optique   | 3          | 7 jours   |
| `network.alarms`    | Alarmes, événements, traps     | 2          | 3 jours   |
| `service.kpi`       | Disponibilité, QoS, SLA        | 3          | 14 jours  |
| `otn.raw.data`      | Données non classifiées        | 1          | 7 jours   |

---

## 📂 Formats de fichiers supportés

| Format       | Extension       | Notes                          |
|--------------|-----------------|--------------------------------|
| CSV          | `.csv`          | Avec ou sans BOM UTF-8         |
| Excel        | `.xlsx` `.xls`  | Première feuille utilisée      |
| XML          | `.xml`          | Structure plate ou imbriquée   |
| JSON         | `.json`         | Liste ou dict avec clé "data"  |
| Texte/Log    | `.txt` `.log`   | KEY=VALUE ou colonnes          |

---

## 🔍 Vérifier les messages dans Kafka

```bash
# Via interface web : http://localhost:8080
# Cliquer sur "Topics" → choisir un topic → "Messages"

# Ou en ligne de commande :
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic otn.kpi.optical \
  --from-beginning
```

---

## 🔄 Prochaine étape : Spark Streaming

La phase 2 consommera ces topics avec **Spark Structured Streaming** pour :
- Calcul de statistiques glissantes (fenêtres temporelles)
- Détection d'anomalies sur BER/OSNR
- Agrégation par nœud OTN
