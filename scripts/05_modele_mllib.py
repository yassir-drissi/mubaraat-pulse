# -*- coding: utf-8 -*-
"""
ÉTAPE 5 : MACHINE LEARNING AVEC SPARK MLlib
===========================================
Problème : CLASSIFICATION BINAIRE
    audience_forte = 1 si l'annonce a plus de visites que le seuil de sa période
    (cible construite à l'étape 4, réglages dans config.yaml > preparation).

Démarche :
  1. préparation dans un Pipeline : Imputer (valeurs manquantes),
     StringIndexer + OneHotEncoder (catégories -> nombres), VectorAssembler
  2. comparaison de 3 modèles sur le même jeu de test :
     régression logistique (référence), Random Forest, Gradient-Boosted Trees
  3. métriques : AUC, accuracy, F1, précision, rappel, matrice de confusion
  4. réglage du GBT par validation croisée (CrossValidator)
  5. contrôle temporel : apprendre sur le passé, tester sur les années récentes
  6. sauvegarde du modèle, des métriques et de l'importance des variables

    python scripts/05_modele_mllib.py
"""
import json
import shutil
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import (LogisticRegression, RandomForestClassifier,
                                       GBTClassifier)
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from commun import CONFIG, chemin, sp, get_spark, arreter, persister, titre

conf = CONFIG["ml"]
var = conf["variables"]
SEED = conf["seed"]
spark = get_spark("Etape5_MLlib")

# =============================================================================
# 1. DONNÉES D'APPRENTISSAGE
# =============================================================================
df = (spark.read.parquet(sp(chemin("silver")))
      .filter("utilisable_ml = 1")
      .withColumn("log_volume_admin", F.log("volume_admin"))
      .withColumn("grade_absent", F.col("niveau_grade").isNull().cast("int"))
      .withColumn("label", F.col(conf["cible"]).cast("double")))
for c in var["a_imputer"] + var["numeriques"]:
    df = df.withColumn(c, F.col(c).cast("double"))
df = persister(df)

titre(f"Jeu d'apprentissage : {df.count()} annonces")
df.groupBy("label").count().show()
train, test = df.randomSplit([1 - conf["part_test"], conf["part_test"]], seed=SEED)
print(f"train = {train.count()}  |  test = {test.count()}")

# =============================================================================
# 2. PRÉPARATION DES VARIABLES (identique pour tous les modèles)
# =============================================================================
cats = var["categorielles"]
preparation = [
    Imputer(strategy="median", inputCols=var["a_imputer"],
            outputCols=[c + "_imp" for c in var["a_imputer"]]),
    *[StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep") for c in cats],
    OneHotEncoder(inputCols=[c + "_idx" for c in cats],
                  outputCols=[c + "_ohe" for c in cats], handleInvalid="keep"),
    VectorAssembler(inputCols=[c + "_ohe" for c in cats]
                              + [c + "_imp" for c in var["a_imputer"]]
                              + var["numeriques"],
                    outputCol="features"),
]

# =============================================================================
# 3. MÉTRIQUES
# =============================================================================
auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")


def evaluer(predictions):
    """AUC + métriques de classification (précision/rappel sur la classe 1)."""
    m = {"auc": auc.evaluate(predictions)}
    for nom, metrique in [("accuracy", "accuracy"), ("f1", "f1"),
                          ("precision", "precisionByLabel"), ("rappel", "recallByLabel")]:
        ev = MulticlassClassificationEvaluator(labelCol="label", metricName=metrique)
        if metrique.endswith("ByLabel"):
            ev.setMetricLabel(1.0)
        m[nom] = ev.evaluate(predictions)
    return {k: round(float(v), 4) for k, v in m.items()}


# =============================================================================
# 4. COMPARAISON DE 3 MODÈLES
# =============================================================================
titre("Comparaison des modeles (jeu de test)")
p_mod = conf["modeles"]
candidats = {
    "Regression logistique":  LogisticRegression(**p_mod["regression_logistique"]),
    "Random Forest":          RandomForestClassifier(seed=SEED, **p_mod["random_forest"]),
    "Gradient-Boosted Trees": GBTClassifier(seed=SEED, **p_mod["gbt"]),
}
resultats = {}
for nom, classifieur in candidats.items():
    debut = time.time()
    modele = Pipeline(stages=preparation + [classifieur]).fit(train)
    resultats[nom] = evaluer(modele.transform(test))
    resultats[nom]["secondes"] = round(time.time() - debut, 1)
    print(f"{nom:<24} {resultats[nom]}")

# =============================================================================
# 5. RÉGLAGE DU GBT PAR VALIDATION CROISÉE
# =============================================================================
conf_cv = conf["validation_croisee"]
gbt = GBTClassifier(seed=SEED)
grille = ParamGridBuilder()
for parametre, valeurs in conf_cv["grille"].items():
    grille = grille.addGrid(gbt.getParam(parametre), valeurs)
grille = grille.build()

titre(f"Validation croisee : {len(grille)} combinaisons x {conf_cv['folds']} folds")
debut = time.time()
cv = CrossValidator(estimator=Pipeline(stages=preparation + [gbt]),
                    estimatorParamMaps=grille, evaluator=auc,
                    numFolds=conf_cv["folds"], seed=SEED, parallelism=2).fit(train)
meilleur = cv.bestModel
gbt_final = meilleur.stages[-1]
meilleurs_params = {p: gbt_final.getOrDefault(gbt_final.getParam(p)) for p in conf_cv["grille"]}
print(f"duree : {time.time() - debut:.0f} s")
print("AUC moyenne par combinaison :", [round(float(a), 4) for a in cv.avgMetrics])
print("Meilleurs parametres :", meilleurs_params)

predictions = persister(meilleur.transform(test))
resultats["GBT optimise (CV)"] = evaluer(predictions)
print("GBT optimise sur le test :", resultats["GBT optimise (CV)"])

confusion = {f"reel_{int(r['label'])}_predit_{int(r['prediction'])}": r["count"]
             for r in predictions.groupBy("label", "prediction").count().collect()}
print("Matrice de confusion :", confusion)

# =============================================================================
# 6. CONTRÔLE TEMPOREL : le modèle marche-t-il sur des années jamais vues ?
# =============================================================================
coupure = conf["annee_coupure_temporelle"]
cle_temporel = f"GBT temporel (<= {coupure} -> apres)"
modele_t = Pipeline(stages=preparation + [GBTClassifier(seed=SEED, **meilleurs_params)]) \
    .fit(df.filter(F.col("annee") <= coupure))
resultats[cle_temporel] = evaluer(modele_t.transform(df.filter(F.col("annee") > coupure)))
print("Controle temporel :", resultats[cle_temporel])

# =============================================================================
# 7. IMPORTANCE DES VARIABLES (quelles variables le GBT utilise le plus ?)
# =============================================================================
attributs = predictions.schema["features"].metadata["ml_attr"]["attrs"]
noms = {a["idx"]: a["name"] for groupe in attributs.values() for a in groupe}
importances = sorted(((noms[i], float(v)) for i, v in
                      enumerate(gbt_final.featureImportances.toArray())),
                     key=lambda x: -x[1])
titre("Variables les plus importantes")
for nom, valeur in importances[:12]:
    print(f"  {nom:<45} {valeur:.3f}")

# =============================================================================
# 8. SAUVEGARDES
# =============================================================================
shutil.rmtree(chemin("modele"), ignore_errors=True)
meilleur.write().overwrite().save(sp(chemin("modele")))
spark.createDataFrame(importances, ["variable", "importance"]) \
     .coalesce(1).write.mode("overwrite").parquet(sp(chemin("gold") / "importance_variables"))
chemin("metriques").write_text(json.dumps({
    "probleme": "classification binaire : audience_forte",
    "taille": {"train": train.count(), "test": test.count()},
    "comparaison": resultats,
    "meilleurs_parametres": meilleurs_params,
    "cv_auc_moyennes": [round(float(a), 4) for a in cv.avgMetrics],
    "matrice_confusion": confusion,
}, ensure_ascii=False, indent=2), encoding="utf-8")
print(f"\nModele sauvegarde -> {CONFIG['chemins']['modele']}")
arreter(spark)
