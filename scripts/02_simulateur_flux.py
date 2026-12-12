# -*- coding: utf-8 -*-
"""
ÉTAPE 3a : SIMULATEUR DE FLUX
=============================
On ne reçoit pas les annonces en direct : on SIMULE leur arrivée.
Le fichier fusionné est découpé par période de publication (un mois par défaut)
et chaque période est déposée dans le dossier surveillé par Spark, avec une
pause entre deux dépôts, comme si le portail emploi-public.ma envoyait ses
nouvelles annonces au fil de l'eau.

    python scripts/02_simulateur_flux.py               (réglages de config.yaml)
    python scripts/02_simulateur_flux.py --delai 0     (tout d'un coup, pour tester)
"""
import argparse
import shutil
import time

import pandas as pd

from commun import CONFIG, chemin

conf = CONFIG["streaming"]
parser = argparse.ArgumentParser()
parser.add_argument("--delai", type=float, default=conf["delai_secondes"],
                    help="secondes entre deux fichiers")
args = parser.parse_args()

annonces = pd.read_csv(chemin("csv_fusion"), dtype=str)
# "2023-06-01T09:19:35Z"[:7] = "2023-06" -> une période = un mois
annonces["periode"] = annonces[conf["colonne_temps"]].str[:conf["granularite_caracteres"]]

# Repartir de zéro : on vide le dossier d'arrivée
shutil.rmtree(chemin("stream_in"), ignore_errors=True)
chemin("stream_in").mkdir(parents=True)
chemin("stream_tmp").mkdir(parents=True, exist_ok=True)

periodes = sorted(annonces["periode"].dropna().unique())
print(f"{len(annonces)} annonces reparties sur {len(periodes)} periodes "
      f"({periodes[0]} -> {periodes[-1]})")

for i, periode in enumerate(periodes, 1):
    lot = annonces[annonces["periode"] == periode].drop(columns="periode")
    # On écrit d'abord dans un dossier temporaire, PUIS on déplace :
    # Spark ne doit jamais lire un fichier à moitié écrit (le déplacement est atomique).
    fichier = chemin("stream_tmp") / f"annonces_{periode}.csv"
    lot.to_csv(fichier, index=False, encoding="utf-8")
    shutil.move(str(fichier), str(chemin("stream_in") / fichier.name))
    print(f"[{i:3d}/{len(periodes)}] {periode} : {len(lot):4d} nouvelles annonces")
    time.sleep(args.delai)

print("Flux termine.")
