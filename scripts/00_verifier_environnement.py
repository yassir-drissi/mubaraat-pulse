# -*- coding: utf-8 -*-
"""
ÉTAPE 0 : VÉRIFIER L'ENVIRONNEMENT AVANT DE LANCER LE PIPELINE
=============================================================
Contrôle Python, les bibliothèques, Java, et (sous Windows) winutils.exe,
puis fait écrire et relire un petit fichier Parquet à Spark.

    python scripts/00_verifier_environnement.py
"""
import importlib
import importlib.metadata
import os
import platform
import shutil
import subprocess
import sys
import tempfile

OK, KO = "[OK] ", "[!!] "
problemes = []

print("Python      :", sys.version.split()[0], "|", sys.executable)

for module in ["pyspark", "pandas", "openpyxl", "requests", "yaml", "flask"]:
    try:
        importlib.import_module(module)
        nom_paquet = "pyyaml" if module == "yaml" else module
        print(OK + f"{module:<10} {importlib.metadata.version(nom_paquet)}")
    except ImportError:
        print(KO + f"{module:<10} manquant")
        problemes.append(f"pip install {'pyyaml' if module == 'yaml' else module}")

java = shutil.which("java")
if java:
    sortie = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()
    print(OK + "java       " + (sortie[0] if sortie else java))
else:
    print(KO + "java introuvable (installer Java 11 ou 17 et definir JAVA_HOME)")
    problemes.append("Java 11/17")

if platform.system() == "Windows":
    hadoop = os.environ.get("HADOOP_HOME")
    winutils = os.path.join(hadoop or "", "bin", "winutils.exe")
    if hadoop and os.path.exists(winutils):
        print(OK + "winutils   " + winutils)
    else:
        print(KO + "HADOOP_HOME/bin/winutils.exe absent : Spark ne pourra pas ecrire de fichiers")
        problemes.append("winutils (voir README, section Windows)")

if "pyspark" not in " ".join(problemes):
    try:
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        from commun import get_spark, sp
        spark = get_spark("Verification")
        dossier = os.path.join(tempfile.mkdtemp(), "test_parquet")
        spark.range(5).write.parquet(sp(dossier))
        n = spark.read.parquet(sp(dossier)).count()
        print(OK + f"Spark {spark.version} : ecriture/lecture Parquet reussie ({n} lignes)")
        # Les workers Python de Spark doivent avoir la meme version que ce script
        from pyspark.sql import functions as F
        version_worker = (spark.range(1).select(F.udf(lambda _: sys.version.split()[0], "string")("id"))
                          .first()[0])
        print(OK + f"workers Python de Spark : {version_worker}")
        spark.stop()
    except Exception as e:                                   # noqa: BLE001
        print(KO + "Spark n'a pas pu ecrire/lire : " + str(e).splitlines()[0][:200])
        problemes.append("Spark (voir le message ci-dessus)")

print("\n" + ("Tout est pret !" if not problemes else "A corriger : " + " | ".join(problemes)))
