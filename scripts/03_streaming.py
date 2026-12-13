# -*- coding: utf-8 -*-
"""
ÉTAPE 3b : INGESTION EN TEMPS RÉEL (Spark Structured Streaming)
===============================================================
Spark surveille le dossier d'arrivée. Chaque nouveau fichier est traité comme
un micro-batch, par deux requêtes de streaming qui tournent en parallèle :

  1. "ingestion" : ajoute l'heure d'ingestion et le fichier source, puis écrit
                   les annonces dans la zone BRONZE (Parquet, mode append)
  2. "kpi_live"  : agrégat en temps réel (annonces, postes, visites par année
                   et type d'employeur), affiché à chaque micro-batch (mode complete)

Lancer dans un 2e terminal, pendant que le simulateur tourne :
    python scripts/03_streaming.py           # s'arrête après N s sans nouveau fichier
    python scripts/03_streaming.py --once    # traite ce qui est déjà là puis s'arrête
                                             # (trigger availableNow, comme sur Databricks)
    python scripts/03_streaming.py --once --apercu
                                             # KPI gardés en mémoire et affichés une seule
                                             # fois à la fin (pratique dans le notebook)
"""
import argparse
import shutil
import time

from pyspark.sql import functions as F

from commun import (CONFIG, chemin, sp, get_spark, arreter, schema_brut, OPTIONS_CSV,
                    titre, SUR_DATABRICKS)

conf = CONFIG["streaming"]
parser = argparse.ArgumentParser()
parser.add_argument("--once", action="store_true", help="trigger availableNow")
parser.add_argument("--apercu", action="store_true", help="KPI en memoire, affiches a la fin")
args = parser.parse_args()

spark = get_spark("Etape3_Streaming")

# Repartir de zéro : le checkpoint mémorise les fichiers déjà lus
shutil.rmtree(chemin("bronze"), ignore_errors=True)
shutil.rmtree(chemin("checkpoints"), ignore_errors=True)
chemin("stream_in").mkdir(parents=True, exist_ok=True)

# =============================================================================
# 1. SOURCE : un dossier de fichiers CSV qui grossit avec le temps
# =============================================================================
flux = (spark.readStream
        .format("csv")
        .options(**OPTIONS_CSV)
        .schema(schema_brut())                 # inferSchema est interdit en streaming
        .option("maxFilesPerTrigger", conf["max_fichiers_par_batch"])
        .load(sp(chemin("stream_in"))))
print("DataFrame en streaming ?", flux.isStreaming)

flux = (flux
        .withColumn("ingestion_ts", F.current_timestamp())
        # _metadata.file_name : nom du fichier lu (colonne cachée des sources fichier)
        .withColumn("fichier_source", F.col("_metadata.file_name")))


def avec_trigger(writer):
    """--once : availableNow (traite tout puis s'arrête). Sinon : micro-batch périodique."""
    if args.once or SUR_DATABRICKS:          # serverless : seul availableNow est garanti
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=conf["trigger"])


# =============================================================================
# 2. SINK 1 : zone bronze (on AJOUTE les nouvelles annonces)
# =============================================================================
ingestion = avec_trigger(
    flux.writeStream
        .queryName("ingestion")
        .format("parquet")
        .outputMode("append")
        .option("path", sp(chemin("bronze")))
        .option("checkpointLocation", sp(chemin("checkpoints") / "ingestion"))
).start()

# =============================================================================
# 3. SINK 2 : indicateurs en temps réel (l'agrégat COMPLET est recalculé)
# =============================================================================
kpi = (flux
       .withColumn("annee", F.substring(conf["colonne_temps"], 1, 4))
       .groupBy("annee", "type_employeur")
       .agg(F.count("*").alias("annonces"),
            F.sum(F.col("nb_postes").cast("int")).alias("postes"),
            F.sum(F.col("nb_visites").cast("long")).alias("visites"))
       .orderBy(F.desc("annee"), "type_employeur"))    # tri autorisé en mode complete

# Aperçu (--apercu) : table en mémoire. En serverless Databricks, le sink "memory"
# n'existe pas : l'aperçu est alors recalculé depuis la zone bronze à la fin.
kpi_en_memoire = args.apercu and not SUR_DATABRICKS
kpi_live = None if (args.apercu and SUR_DATABRICKS) else avec_trigger(
    kpi.writeStream
       .queryName("kpi_live")
       .format("memory" if kpi_en_memoire else "console")   # memory = table SQL "kpi_live"
       .outputMode("complete")
       .option("numRows", conf["lignes_affichees"])
       .option("truncate", "false")
       .option("checkpointLocation", sp(chemin("checkpoints") / "kpi_live"))
).start()

# =============================================================================
# 4. SUIVI : on affiche la progression et on s'arrête quand le flux se tarit
# =============================================================================
if args.once or SUR_DATABRICKS:
    # availableNow : on attend que tous les fichiers présents soient traités, puis on
    # arrête le stream nous-mêmes. En serverless, le stream peut rester « actif » une
    # fois son travail fini : on lit donc son état (status) plutôt que d'attendre sa fin.
    calme = 0                        # nombre de vérifications consécutives sans travail
    while ingestion.isActive and calme < 3:
        etat = ingestion.status
        a_commence = len(ingestion.recentProgress) > 0
        inactif = not etat["isDataAvailable"] and not etat["isTriggerActive"]
        calme = calme + 1 if (a_commence and inactif) else 0
        time.sleep(2)
    if ingestion.isActive:
        ingestion.stop()
    batchs = [p for p in ingestion.recentProgress if (p["numInputRows"] or 0) > 0]
    print(f"[ingestion] {len(batchs)} micro-batchs traites "
          f"({conf['max_fichiers_par_batch']} fichier(s) par micro-batch)")

derniere_activite, dernier_batch = time.time(), -1
while ingestion.isActive:
    progres = ingestion.lastProgress
    # Selon la version (Spark local ou Spark Connect sur Databricks), un champ
    # de progression peut être vide (None) : on le traite comme 0.
    lignes = (progres["numInputRows"] or 0) if progres else 0
    if progres and progres["batchId"] != dernier_batch and lignes > 0:
        dernier_batch, derniere_activite = progres["batchId"], time.time()
        vitesse = progres["processedRowsPerSecond"] or 0
        print(f"[ingestion] batch {progres['batchId']:3d} | {lignes:5d} lignes | {vitesse:.0f} lignes/s")
    if not args.once and time.time() - derniere_activite > conf["arret_inactivite_secondes"]:
        print(f"Aucun nouveau fichier depuis {conf['arret_inactivite_secondes']} s : arret.")
        break
    time.sleep(1)

for requete in (ingestion, kpi_live):
    if requete is not None and requete.isActive:
        requete.processAllAvailable()
        requete.stop()

if args.apercu:
    titre("KPI temps reel (etat final)")
    etat_final = (spark.sql("SELECT * FROM kpi_live") if kpi_en_memoire else
                  kpi.sparkSession.read.parquet(sp(chemin("bronze")))
                  .withColumn("annee", F.substring(conf["colonne_temps"], 1, 4))
                  .groupBy("annee", "type_employeur")
                  .agg(F.count("*").alias("annonces"),
                       F.sum(F.col("nb_postes").cast("int")).alias("postes"),
                       F.sum(F.col("nb_visites").cast("long")).alias("visites"))
                  .orderBy(F.desc("annee"), "type_employeur"))
    etat_final.show(conf["lignes_affichees"], truncate=False)

titre(f"Zone bronze : {spark.read.parquet(sp(chemin('bronze'))).count()} annonces ingerees")
arreter(spark)
