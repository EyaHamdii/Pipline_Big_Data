# ============================================================
#  Configuration Kafka - Projet PFE OTN
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"  # Adresse du broker Kafka

# ------ Topics ------
TOPICS = {
    "optical": "otn.kpi.optical",    # BER, OSNR, latence optique
    "alarms":  "network.alarms",     # Alarmes et événements
    "service": "service.kpi",        # Disponibilité, QoS
    "raw":     "otn.raw.data",       # Données brutes (tout type)
}

# ------ Dossier surveillé ------
WATCH_FOLDER = "./data/input"

# ------ Formats supportés ------
SUPPORTED_FORMATS = [".csv", ".xlsx", ".xls", ".xml", ".json", ".txt", ".log"]

# ------ Mapping colonnes KPI → topic ------
# Si une colonne contient un de ces mots-clés → topic correspondant
KPI_TOPIC_MAPPING = {
    "optical": ["ber", "osnr", "latency", "power", "optical", "wavelength",
                "attenuation", "snr", "otn", "odu", "otu"],
    "alarms":  ["alarm", "alert", "fault", "severity", "event",
                "trap", "critical", "warning", "error"],
    "service": ["availability", "qos", "throughput", "packet_loss",
                "jitter", "uptime", "service", "sla"],
}


# ------ Producer settings ------
PRODUCER_CONFIG = {
    "bootstrap.servers":             KAFKA_BOOTSTRAP_SERVERS, # adresse du broker Kafka
    "client.id":                     "otn-kpi-producer",      # identifiant du client Kafka
    "acks":                          "1",                     # confirmation du leader uniquement
    "retries":                       3,                       # 3 tentatives en cas d’échec
    "queue.buffering.max.messages":  1000000,                 # buffer de 1M messages
    "queue.buffering.max.kbytes":    524288,                  # 3 tentatives en cas d’échec
    "queue.buffering.max.ms":        500,                     # attente avant envoi du batch
    "batch.num.messages":            10000,                   # 10k messages par batch
    "compression.type":              "lz4",                   # compression rapide des messages
    "socket.send.buffer.bytes":      1048576,                 # buffer socket de 1MB
}

