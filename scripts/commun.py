# -*- coding: utf-8 -*-
"""
Outils partagés par tous les scripts du projet.

    CONFIG        : le contenu de config.yaml (dictionnaire)
    chemin(cle)   : chemin absolu d'une entrée de la section "chemins"
    get_spark()   : session Spark configurée depuis config.yaml
    sp(chemin)    : chemin au format attendu par Spark (slashes, même sous Windows)
    SCHEMA_BRUT   : schéma des CSV (toutes les colonnes en texte)
    OPTIONS_CSV   : options de lecture CSV communes au batch et au streaming
"""
import os
import sys
from pathlib import Path

import yaml

BASE = Path(__file__).resolve().parent.parent              # dossier Projet

# Par défaut on lit config.yaml. La variable d'environnement PROJET_CONFIG permet
# d'utiliser un autre fichier (ex. tests/config_ci.yaml pour l'intégration continue).
FICHIER_CONFIG = BASE / os.environ.get("PROJET_CONFIG", "config.yaml")
CONFIG = yaml.safe_load(FICHIER_CONFIG.read_text(encoding="utf-8"))


def chemin(cle):
    """Chemin absolu d'une entrée de config.yaml > chemins."""
    return BASE / CONFIG["chemins"][cle]


def sp(p):
    """Spark attend des chemins avec des '/' : on convertit (utile sous Windows)."""
    return Path(p).as_posix()


# Colonnes des CSV : type_employeur (ajoutée à la collecte) + les 13 colonnes sources
COLONNES = ["type_employeur"] + CONFIG["collecte"]["colonnes"]

# Options CSV : les intitulés contiennent des virgules, des guillemets
# et parfois des retours à la ligne.
OPTIONS_CSV = {"header": "true", "multiLine": "true", "quote": '"',
               "escape": '"', "encoding": "UTF-8"}


# Sur Databricks, la variable DATABRICKS_RUNTIME_VERSION existe : la session Spark
# est fournie par le notebook (serverless), on la réutilise sans la reconfigurer.
SUR_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(nom_application):
    """Crée (en local) ou récupère (sur Databricks) la session Spark du projet."""
    from pyspark.sql import SparkSession
    if SUR_DATABRICKS:
        # En serverless, MLlib a besoin d'un dossier temporaire dans un Volume Unity Catalog
        ml_temp = CONFIG.get("databricks", {}).get("ml_temp")
        if ml_temp:
            os.environ.setdefault("SPARKML_TEMP_DFS_PATH", ml_temp)
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.ansi.enabled", str(CONFIG["spark"]["ansi"]).lower())
        return spark

    # Le projet impose SON environnement, quelles que soient les variables
    # globales de la machine (ex. réglages laissés par d'autres TP) :
    #  - les workers Python de Spark = le Python qui lance le script
    #    (sinon erreur PYTHON_VERSION_MISMATCH) ;
    #  - le moteur Spark = celui installé avec PySpark (même version).
    import pyspark
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)
    # Spark tourne sur localhost (évite des erreurs réseau, VPN, Windows).
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")

    conf = CONFIG["spark"]
    spark = (SparkSession.builder
             .appName(nom_application)
             .master(conf["master"])
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.sql.shuffle.partitions", str(conf["shuffle_partitions"]))
             .config("spark.sql.session.timeZone", conf["timezone"])
             .config("spark.sql.ansi.enabled", str(conf["ansi"]).lower())
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel(conf["log_level"])
    return spark


def arreter(spark):
    """Arrête Spark en local. Sur Databricks, la session appartient au notebook."""
    if not SUR_DATABRICKS:
        spark.stop()


def persister(df):
    """Garde un DataFrame en mémoire (cache). Non disponible en serverless Databricks."""
    return df if SUR_DATABRICKS else df.cache()


def schema_brut():
    """Schéma explicite (obligatoire en streaming) : tout en texte à ce stade."""
    from pyspark.sql.types import StructType, StructField, StringType
    return StructType([StructField(c, StringType(), True) for c in COLONNES])


def titre(texte):
    """Affiche un titre de section lisible dans la console."""
    print("\n" + "=" * 70 + f"\n {texte}\n" + "=" * 70)
