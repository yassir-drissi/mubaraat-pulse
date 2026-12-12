# -*- coding: utf-8 -*-
"""
ÉTAPE 2 : COLLECTE DES DONNÉES
==============================
Télécharge les jeux de données listés dans config.yaml (section "collecte")
depuis le portail data.gov.ma, les convertit en CSV et les fusionne.

    python scripts/01_collecte.py               (télécharge depuis data.gov.ma)
    python scripts/01_collecte.py --hors-ligne  (réutilise les XLSX déjà dans data/raw)

Sorties : data/raw/*.xlsx (originaux), data/csv/*.csv, data/csv/concours_all.csv,
          data/sources.json (liens des fiches + date de téléchargement)

Remarque : la collecte ne NETTOIE rien. Elle conserve la donnée telle que
publiée ; le nettoyage est le rôle de Spark SQL (étape 4).
"""
import argparse
import json
from datetime import datetime

import pandas as pd
import requests

from commun import CONFIG, chemin, titre

conf = CONFIG["collecte"]
parser = argparse.ArgumentParser()
parser.add_argument("--hors-ligne", action="store_true", help="ne pas telecharger, utiliser data/raw")
args = parser.parse_args()
chemin("raw").mkdir(parents=True, exist_ok=True)
chemin("csv").mkdir(parents=True, exist_ok=True)


def url_du_fichier(identifiant):
    """data.gov.ma est un portail CKAN : l'API package_show décrit un jeu de
    données et ses fichiers. On y lit l'URL du fichier Excel (plus robuste
    qu'une URL copiée à la main : une nouvelle version est prise automatiquement)."""
    reponse = requests.get(conf["api_ckan"], params={"id": identifiant},
                           timeout=conf["timeout_secondes"])
    reponse.raise_for_status()
    ressources = reponse.json()["result"]["resources"]
    excel = [r for r in ressources if r["format"].upper() in conf["formats_acceptes"]]
    return excel[0]["url"]


sources, tables = [], []
for type_employeur, identifiant in conf["jeux"].items():
    titre(type_employeur)

    # 1. Téléchargement du fichier original (ou réutilisation hors ligne)
    fichier_xlsx = chemin("raw") / f"concours_{type_employeur}.xlsx"
    if args.hors_ligne:
        url = "(hors ligne)"
        print(f"hors ligne : {fichier_xlsx.name}")
    else:
        url = url_du_fichier(identifiant)
        contenu = requests.get(url, timeout=conf["timeout_secondes"]).content
        fichier_xlsx.write_bytes(contenu)
        print(f"telecharge : {fichier_xlsx.name} ({len(contenu) / 1024:.0f} Ko)")

    # 2. Lecture brute (tout en texte) et renommage des colonnes
    df = pd.read_excel(fichier_xlsx, dtype=str)
    if df.shape[1] != len(conf["colonnes"]):
        raise ValueError(f"{df.shape[1]} colonnes trouvees, {len(conf['colonnes'])} attendues")
    df.columns = conf["colonnes"]
    df.insert(0, "type_employeur", type_employeur)

    # 3. Un CSV par source
    fichier_csv = chemin("csv") / f"concours_{type_employeur}.csv"
    df.to_csv(fichier_csv, index=False, encoding="utf-8")
    print(f"{len(df)} annonces -> {fichier_csv.name}")

    tables.append(df)
    sources.append({"type_employeur": type_employeur,
                    "fiche": conf["url_fiche"] + identifiant,
                    "url_fichier": url, "lignes": len(df)})

# 4. Fusion des sources en un seul fichier
fusion = pd.concat(tables, ignore_index=True)
fusion.to_csv(chemin("csv_fusion"), index=False, encoding="utf-8")

# Les liens ne sont enregistrés qu'après un vrai téléchargement
if not args.hors_ligne:
    chemin("sources").write_text(json.dumps(
        {"telecharge_le": datetime.now().isoformat(timespec="seconds"), "jeux": sources},
        ensure_ascii=False, indent=2), encoding="utf-8")

titre(f"TOTAL : {len(fusion)} annonces -> {chemin('csv_fusion').name}")
print(fusion["type_employeur"].value_counts().to_string())
