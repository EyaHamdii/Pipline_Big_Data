"""
spark/profiling/report_generator.py
-------------------------------------
Génère un rapport HTML interactif du profiling.
Le rapport contient toutes les sections avec code couleur et décisions suggérées.
"""

import pandas as pd
import os
from datetime import datetime
from config_spark import SAMPLE_SIZE, MISSING_THRESHOLD_DROP, MISSING_THRESHOLD_IMPUTE, CORRELATION_THRESHOLD, IQR_MULTIPLIER


def _color_missing(pct, drop_thresh, impute_thresh):
    if pct >= drop_thresh:
        return "#ffcccc"
    elif pct >= impute_thresh:
        return "#fff3cd"
    elif pct > 0:
        return "#d4edda"
    return "#ffffff"


def _df_to_html(df: pd.DataFrame, classes="table") -> str:
    if df is None or df.empty:
        return "<p><em>Aucune donnée.</em></p>"
    return df.to_html(index=False, border=0, classes=classes,
                      escape=False, float_format=lambda x: f"{x:.4f}")


def _corr_to_html(corr_df: pd.DataFrame) -> str:
    """Matrice de corrélation colorée (rouge = forte, bleu = faible)."""
    if corr_df is None or corr_df.empty:
        return "<p><em>Pas assez de colonnes numériques.</em></p>"

    def color_cell(val):
        if pd.isna(val):
            return "background-color:#f0f0f0"
        abs_val = abs(val)
        if abs_val >= 0.9:
            return "background-color:#d73027;color:white"
        elif abs_val >= 0.7:
            return "background-color:#f46d43;color:white"
        elif abs_val >= 0.5:
            return "background-color:#fdae61"
        elif abs_val >= 0.3:
            return "background-color:#fee090"
        else:
            return "background-color:#e0f3f8"

    styled = corr_df.style.map(color_cell).format("{:.3f}")
    return styled.to_html()


def generate_html_report(results: dict, output_path: str):
    """Génère le rapport HTML complet."""
    ov      = results["overview"]
    dn      = results["dup_names"]
    dc      = results["dup_corr"]
    miss    = results["missing"]
    dups    = results["duplicates"]
    stats   = results["stats"]
    out     = results["outliers"]
    card    = results["cardinality"]
    corr    = results["corr_matrix"]

    now = datetime.now().strftime("%d/%m/%Y %H:%M")

    # ── badges résumé ──────────────────────────────────────────
    total_issues = len(dn) + len(dc) + sum(1 for m in miss if m["null_count"] > 0) \
                  + (1 if dups["duplicates"] > 0 else 0) + len(out)
    badge_color = "#dc3545" if total_issues > 10 else \
                  "#ffc107" if total_issues > 3  else "#28a745"

    # ── section 2 : colonnes dupliquées par nom ─────────────────
    sec_dup_names = ""
    if dn:
        rows = "".join(
            f"<tr><td>{d['col_a']}</td><td>{d['col_b']}</td>"
            f"<td>{d['reason']}</td><td>{d['action']}</td></tr>"
            for d in dn
        )
        sec_dup_names = f"""
        <table class='table'>
          <thead><tr>
            <th>Colonne A</th><th>Colonne B</th><th>Raison</th><th>Action Phase 2</th>
          </tr></thead>
          <tbody>{rows}</tbody>
        </table>"""
    else:
        sec_dup_names = "<p class='ok'>✅ Aucune colonne avec le même nom détectée.</p>"

    # ── section 3 : corrélation ─────────────────────────────────
    sec_dup_corr = ""
    if dc:
        rows = "".join(
            f"<tr><td>{d['col_a']}</td><td>{d['col_b']}</td>"
            f"<td><b>{d['correlation']}</b></td>"
            f"<td>{d['reason']}</td><td>{d['action']}</td></tr>"
            for d in dc
        )
        sec_dup_corr = f"""
        <table class='table'>
          <thead><tr>
            <th>Colonne A</th><th>Colonne B</th>
            <th>Corrélation</th><th>Raison</th><th>Action Phase 2</th>
          </tr></thead>
          <tbody>{rows}</tbody>
        </table>"""
    else:
        sec_dup_corr = "<p class='ok'>✅ Aucune paire fortement corrélée détectée.</p>"

    # ── section 4 : valeurs manquantes ──────────────────────────
    from config_spark import MISSING_THRESHOLD_DROP, MISSING_THRESHOLD_IMPUTE
    miss_rows = ""
    for m in miss:
        bg = _color_missing(m["pct"], MISSING_THRESHOLD_DROP, MISSING_THRESHOLD_IMPUTE)
        bar_w = min(int(m["pct"]), 100)
        bar = f"<div style='background:#dc3545;width:{bar_w}%;height:8px;border-radius:4px'></div>"
        miss_rows += (
            f"<tr style='background:{bg}'>"
            f"<td>{m['column']}</td>"
            f"<td>{m['null_count']:,}</td>"
            f"<td>{m['pct']}% {bar}</td>"
            f"<td>{m['priority']}</td>"
            f"<td>{m['decision']}</td>"
            f"</tr>"
        )

    # ── section 5 : doublons ────────────────────────────────────
    dup_color = "#ffcccc" if dups["duplicates"] > 0 else "#d4edda"
    sec_dups = f"""
    <div style='background:{dup_color};padding:12px;border-radius:8px'>
      <b>Lignes totales :</b> {dups['total']:,} &nbsp;|&nbsp;
      <b>Lignes distinctes :</b> {dups['distinct']:,} &nbsp;|&nbsp;
      <b>Doublons :</b> {dups['duplicates']:,} ({dups['pct']}%)<br>
      <b>Action :</b> {dups['action']}
    </div>"""

    # ── section 7 : outliers ─────────────────────────────────────
    sec_out = ""
    if out:
        rows = "".join(
            f"<tr><td>{o['column']}</td><td>{o['q1']}</td><td>{o['q3']}</td>"
            f"<td>{o['iqr']}</td><td>{o['lower']}</td><td>{o['upper']}</td>"
            f"<td><b>{o['outliers']:,}</b></td><td>{o['pct']}%</td>"
            f"<td>{o['action']}</td></tr>"
            for o in out
        )
        sec_out = f"""
        <table class='table'>
          <thead><tr>
            <th>Colonne</th><th>Q1</th><th>Q3</th><th>IQR</th>
            <th>Borne Inf</th><th>Borne Sup</th>
            <th>Nb Outliers</th><th>%</th><th>Action</th>
          </tr></thead>
          <tbody>{rows}</tbody>
        </table>"""
    else:
        sec_out = "<p class='ok'>✅ Aucune valeur aberrante détectée.</p>"

    # ── section 8 : cardinalité ──────────────────────────────────
    card_rows = "".join(
        f"<tr><td>{c['column']}</td><td>{c['n_unique']:,}</td>"
        f"<td>{c['pct_unique']}%</td><td>{c['flag']}</td>"
        f"<td>{c['action']}</td></tr>"
        for c in card
    )

    # ── stats descriptives ───────────────────────────────────────
    stats_html = _df_to_html(stats)

    # ── matrice corrélation ──────────────────────────────────────
    corr_html = _corr_to_html(corr)

    # ── schéma ──────────────────────────────────────────────────
    schema_rows = "".join(
        f"<tr><td>{name}</td><td><code>{dtype}</code></td></tr>"
        for name, dtype in ov["schema"]
    )

    # ── aperçu données ───────────────────────────────────────────
    sample_html = _df_to_html(ov["sample"])

    # ══════════════════════════════════════════════════════════════
    # ASSEMBLAGE HTML
    # ══════════════════════════════════════════════════════════════
    html = f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <title>Rapport Profiling — {ov['filename']}</title>
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{ font-family: 'Segoe UI', sans-serif; background: #f4f6f9;
            color: #1f2937; font-size: 14px; }}
    .header {{ background: linear-gradient(135deg, #fe6500, #f58318);
              color: white; padding: 32px 40px; }}
    .header h1 {{ font-size: 26px; font-weight: 600; }}
    .header p  {{ color: #ffffff; margin-top: 6px; }}
    .badges {{ display: flex; gap: 16px; margin-top: 20px; flex-wrap: wrap; }}
    .badge {{ background: rgba(255,255,255,0.1); padding: 8px 16px;
              border-radius: 20px; font-size: 13px; }}
    .badge b {{ color: #ffeee4; }}
    .alert-badge {{ background: {badge_color}; padding: 8px 20px;
                    border-radius: 20px; font-weight: 600; }}
    .container {{ max-width: 1400px; margin: 0 auto; padding: 32px 24px; }}
    .section {{ background: white; border-radius: 12px; padding: 24px;
                margin-bottom: 24px;  overflow-x: auto; 
                box-shadow: 0 2px 8px rgba(0,0,0,0.06); }}
    .section h2 {{ font-size: 17px; font-weight: 600; margin-bottom: 16px;
                  padding-bottom: 10px; border-bottom: 2px solid #111827; color: #111827;
                  display: flex; align-items: center; gap: 8px; }}
    .table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
    .table th {{ background: #fe6500; color: white; padding: 10px 12px;
                text-align: left; }}
    .table td {{ padding: 8px 12px; border-bottom: 1px solid #e2e8f0; }}
    .table tr:hover td {{ background: #f8fafc; }}
    .ok {{ color: #16a34a; font-weight: 500; padding: 8px; }}
    .stat-grid {{ display: grid; grid-template-columns: repeat(4, 1fr);
                  gap: 16px; margin-bottom: 16px; }}
    .stat-card {{ background: #f8fafc; border-radius: 8px; padding: 16px;
                  border-left: 4px solid #f58318; }}
    .stat-card .label {{ font-size: 12px; color: #f58318; }}
    .stat-card .value {{ font-size: 22px; font-weight: 700;
                        color: #111827; margin-top: 4px; }}
    .toc {{ display: flex; gap: 12px; flex-wrap: wrap; margin-bottom: 24px; }}
    .toc a {{ background: #fe6500; color: white; padding: 6px 14px;
              border-radius: 6px; text-decoration: none; font-size: 12px; }}
    .toc a:hover {{ background: #3b82f6; }}
    pre {{ background: #f1f5f9; padding: 12px; border-radius: 6px;
        font-size: 12px; }}
  </style>
</head>
<body>

<div class="header">
  <h1>📊 Rapport de Profiling Automatique</h1>
  <p>Fichier : <b>{ov['filename']}</b> — Généré le {now}</p>
  <div class="badges">
    <div class="badge"><b>{ov['n_rows']:,}</b> lignes</div>
    <div class="badge"><b>{ov['n_cols']}</b> colonnes</div>
    <div class="badge"><b>{len(ov['num_cols'])}</b> numériques</div>
    <div class="badge"><b>{len(ov['cat_cols'])}</b> catégorielles</div>
    <div class="badge alert-badge">⚠️ {total_issues} problèmes détectés</div>
  </div>
</div>

<div class="container">

  <!-- Navigation -->
  <div class="toc">
    <a href="#overview">1. Aperçu</a>
    <a href="#dup_names">2. Doublons de noms</a>
    <a href="#dup_corr">3. Corrélations</a>
    <a href="#missing">4. Valeurs manquantes</a>
    <a href="#dups">5. Lignes dupliquées</a>
    <a href="#stats">6. Statistiques</a>
    <a href="#outliers">7. Valeurs aberrantes</a>
    <a href="#cardinality">8. Cardinalité</a>
    <a href="#corr_matrix">9. Matrice corrélation</a>
  </div>

  <!-- 1. APERÇU -->
  <div class="section" id="overview">
    <h2>1. Aperçu général</h2>
    <div class="stat-grid">
      <div class="stat-card">
        <div class="label">Lignes</div>
        <div class="value">{ov['n_rows']:,}</div>
      </div>
      <div class="stat-card">
        <div class="label">Colonnes</div>
        <div class="value">{ov['n_cols']}</div>
      </div>
      <div class="stat-card">
        <div class="label">Colonnes numériques</div>
        <div class="value">{len(ov['num_cols'])}</div>
      </div>
      <div class="stat-card">
        <div class="label">Colonnes catégorielles</div>
        <div class="value">{len(ov['cat_cols'])}</div>
      </div>
    </div>

    <h3 style="margin-bottom:10px">Schéma des colonnes</h3>
    <table class='table'>
      <thead><tr><th>Colonne</th><th>Type Spark</th></tr></thead>
      <tbody>{schema_rows}</tbody>
    </table>

    <h3 style="margin:16px 0 10px">Aperçu des données ({SAMPLE_SIZE} premières lignes)</h3>
    {sample_html}
  </div>

  <!-- 2. DOUBLONS DE NOMS -->
  <div class="section" id="dup_names">
    <h2>🔎 2. Colonnes dupliquées par nom ({len(dn)} détectées)</h2>
    {sec_dup_names}
  </div>

  <!-- 3. COLONNES QUASI-IDENTIQUES PAR CORRÉLATION -->
  <div class="section" id="dup_corr">
    <h2>📊 3. Colonnes quasi-identiques par corrélation ({len(dc)} paires)</h2>
    <p style="color:#64748b;margin-bottom:12px">
      Seuil : corrélation ≥ {CORRELATION_THRESHOLD} — ces colonnes seront
      candidates à suppression en Phase 2
    </p>
    {sec_dup_corr}
  </div>

  <!-- 4. VALEURS MANQUANTES -->
  <div class="section" id="missing">
    <h2>❓ 4. Valeurs manquantes</h2>
    <p style="color:#64748b;margin-bottom:12px">
      🔴 ≥ {MISSING_THRESHOLD_DROP}% → Supprimer &nbsp;|&nbsp;
      🟡 ≥ {MISSING_THRESHOLD_IMPUTE}% → Imputer &nbsp;|&nbsp;
      🟢 &lt; {MISSING_THRESHOLD_IMPUTE}% → Peu de manquants
    </p>
    <table class='table'>
      <thead><tr>
        <th>Colonne</th><th>Nb manquants</th>
        <th>Pourcentage</th><th>Priorité</th><th>Décision suggérée</th>
      </tr></thead>
      <tbody>{miss_rows}</tbody>
    </table>
  </div>

  <!-- 5. DOUBLONS LIGNES -->
  <div class="section" id="dups">
    <h2>🔁 5. Lignes dupliquées</h2>
    {sec_dups}
  </div>

  <!-- 6. STATISTIQUES DESCRIPTIVES -->
  <div class="section" id="stats">
    <h2>📈 6. Statistiques descriptives (colonnes numériques)</h2>
    {stats_html}
  </div>

  <!-- 7. VALEURS ABERRANTES -->
  <div class="section" id="outliers">
    <h2>🎯 7. Valeurs aberrantes — Méthode IQR (multiplicateur {IQR_MULTIPLIER})</h2>
    {sec_out}
  </div>

  <!-- 8. CARDINALITÉ -->
  <div class="section" id="cardinality">
    <h2>🃏 8. Cardinalité des colonnes</h2>
    <table class='table'>
      <thead><tr>
        <th>Colonne</th><th>Valeurs uniques</th>
        <th>% unique</th><th>Diagnostic</th><th>Action</th>
      </tr></thead>
      <tbody>{card_rows}</tbody>
    </table>
  </div>

  <!-- 9. MATRICE DE CORRÉLATION -->
  <div class="section" id="corr_matrix">
    <h2>🔗 9. Matrice de corrélation (Pearson)</h2>
    <p style="color:#64748b;margin-bottom:12px">
      🔴 ≥ 0.9 (quasi-identiques) &nbsp;
      🟠 ≥ 0.7 (forte) &nbsp;
      🟡 ≥ 0.5 (modérée) &nbsp;
      🔵 &lt; 0.3 (faible)
    </p>
    <div style="overflow-x:auto">
      {corr_html}
    </div>
  </div>

  <div style="text-align:center;color:#94a3b8;padding:20px;font-size:12px">
    Rapport généré automatiquement par OTN-KPI Profiler — PFE Big Data DataOps
  </div>

</div>
</body>
</html>"""

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"\n✅ Rapport HTML généré : {os.path.abspath(output_path)}")
    return output_path
