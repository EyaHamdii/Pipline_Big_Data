"""
utils/file_parser.py
--------------------
Parse automatiquement n'importe quel fichier KPI OTN
Formats supportés : CSV, Excel, XML, JSON, TXT/LOG
"""

import os
import csv
import json
import xml.etree.ElementTree as ET
import logging
from datetime import datetime
from typing import List, Dict

logger = logging.getLogger(__name__)


def detect_format(filepath: str) -> str:
    """Détecte le format du fichier par son extension."""
    ext = os.path.splitext(filepath)[1].lower()
    return ext


def parse_file(filepath: str) -> List[Dict]:
    """
    Parse le fichier et retourne une liste de dicts (un dict = une ligne/mesure KPI).
    Ajoute automatiquement : timestamp d'ingestion, nom du fichier source.
    """
    ext = detect_format(filepath)
    filename = os.path.basename(filepath)

    logger.info(f"📂 Parsing fichier : {filename} (format: {ext})")

    records = []

    if ext == ".csv":
        records = _parse_csv(filepath)

    elif ext in (".xlsx", ".xls"):
        records = _parse_excel(filepath)

    elif ext == ".xml":
        records = _parse_xml(filepath)

    elif ext == ".json":
        records = _parse_json(filepath)

    elif ext in (".txt", ".log"):
        records = _parse_txt(filepath)

    else:
        logger.warning(f"⚠️  Format non supporté : {ext}")
        return []

    # Enrichissement : métadonnées d'ingestion
    ingestion_time = datetime.utcnow().isoformat() + "Z"
    for r in records:
        r["_source_file"]      = filename
        r["_ingestion_time"]   = ingestion_time
        r["_format"]           = ext.lstrip(".")

    logger.info(f"✅ {len(records)} enregistrements parsés depuis {filename}")
    return records


# ──────────────────────────────────────────────
#  Parsers individuels
# ──────────────────────────────────────────────

def _parse_csv(filepath: str) -> List[Dict]:
    records = []
    with open(filepath, newline='', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Nettoyage : strip espaces sur clés et valeurs
            clean = {k.strip(): v.strip() for k, v in row.items() if k}
            records.append(clean)
    return records


def _parse_excel(filepath: str) -> List[Dict]:
    try:
        import openpyxl
    except ImportError:
        logger.error("❌ openpyxl non installé. Lancez : pip install openpyxl")
        return []

    wb = openpyxl.load_workbook(filepath, data_only=True)
    ws = wb.active
    records = []

    headers = [str(cell.value).strip() if cell.value else f"col_{i}"
            for i, cell in enumerate(next(ws.iter_rows(min_row=1, max_row=1)))]

    for row in ws.iter_rows(min_row=2, values_only=True):
        record = {}
        for header, value in zip(headers, row):
            record[header] = str(value) if value is not None else ""
        records.append(record)

    return records


def _parse_xml(filepath: str) -> List[Dict]:
    records = []
    tree = ET.parse(filepath)
    root = tree.getroot()

    # Cherche les éléments répétés (mesures)
    # Essaie différentes profondeurs
    children = list(root)
    if not children:
        return []

    # Si les enfants directs ressemblent à des enregistrements
    sample = children[0]
    if len(list(sample)) > 0:
        # Structure : root > record > fields
        target_nodes = children
    else:
        # Structure plate : root > fields directement
        target_nodes = [root]

    for node in target_nodes:
        record = {}
        # Attributs XML comme champs
        record.update(node.attrib)
        # Éléments enfants comme champs
        for child in node:
            tag = child.tag.split("}")[-1]  # Retire le namespace si présent
            record[tag] = child.text.strip() if child.text else ""
        if record:
            records.append(record)

    return records


def _parse_json(filepath: str) -> List[Dict]:
    with open(filepath, encoding='utf-8') as f:
        data = json.load(f)

    # JSON peut être une liste ou un dict avec une clé de données
    if isinstance(data, list):
        return [_flatten(item) for item in data]

    elif isinstance(data, dict):
        # Cherche une clé qui contient une liste (ex: "data", "records", "kpis")
        for key in ["data", "records", "kpis", "measurements", "results"]:
            if key in data and isinstance(data[key], list):
                return [_flatten(item) for item in data[key]]
        # Sinon, traite le dict entier comme un seul enregistrement
        return [_flatten(data)]

    return []


def _parse_txt(filepath: str) -> List[Dict]:
    """
    Parse les fichiers texte/log.
    Supporte deux formats :
      - "CLE=VALEUR" par ligne
      - Lignes délimitées par espace/tab (auto-détection)
    """
    records = []

    with open(filepath, encoding='utf-8', errors='replace') as f:
        lines = [l.rstrip() for l in f if l.strip()]

    if not lines:
        return []

    # Détection : format "KEY=VALUE" ?
    if '=' in lines[0]:
        record = {}
        for line in lines:
            if '=' in line:
                k, _, v = line.partition('=')
                record[k.strip()] = v.strip()
            else:
                # Ligne vide = séparateur entre enregistrements
                if record:
                    records.append(record)
                    record = {}
        if record:
            records.append(record)

    else:
        # Format tabulaire : 1ère ligne = headers (ou auto-nommés)
        parts0 = lines[0].split()
        # Heuristique : si la 1ère ligne ressemble à des headers (pas que des chiffres)
        is_header = any(not p.replace('.', '').replace('-', '').isnumeric()
                        for p in parts0)
        if is_header:
            headers = parts0
            data_lines = lines[1:]
        else:
            headers = [f"field_{i}" for i in range(len(parts0))]
            data_lines = lines

        for line in data_lines:
            parts = line.split()
            record = {h: (parts[i] if i < len(parts) else "")
                    for i, h in enumerate(headers)}
            records.append(record)

    return records


# ──────────────────────────────────────────────
#  Utilitaires
# ──────────────────────────────────────────────

def _flatten(obj: dict, parent_key: str = '', sep: str = '_') -> dict:
    """Aplatit un dict imbriqué en dict plat."""
    items = {}
    for k, v in obj.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.update(_flatten(v, new_key, sep))
        elif isinstance(v, list):
            items[new_key] = json.dumps(v)
        else:
            items[new_key] = str(v) if v is not None else ""
    return items