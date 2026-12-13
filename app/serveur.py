# -*- coding: utf-8 -*-
"""
ÉTAPE 6 : APPLICATION (backend Apache Spark + interface web)
============================================================
Le serveur Flask garde UNE session Spark ouverte. Chaque page de l'interface
appelle une route /api/... ; la route exécute une requête Spark SQL (sur les
zones gold, silver et bronze) ou le modèle MLlib, puis renvoie du JSON.

    python app/serveur.py          puis ouvrir http://127.0.0.1:8000

Routes :
    GET  /api/resume          indicateurs clés + annonces par année
    GET  /api/analyses        familles, mois, jours, durée, administrations
    GET  /api/flux            état de l'ingestion streaming (zone bronze)
    GET  /api/annonces        dernières annonces (zone silver)
    GET  /api/modele          métriques et importance des variables
    GET  /api/options         listes pour le formulaire de prédiction
    POST /api/predire         probabilité d'audience forte + recommandations
"""
import json
import math
import re
import sys
from datetime import date, datetime
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from commun import CONFIG, chemin, sp, get_spark, persister  # noqa: E402

from pyspark.ml import PipelineModel  # noqa: E402

DOSSIER_STATIQUE = Path(__file__).resolve().parent / "static"
JOURS = ["dimanche", "lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi"]

# =============================================================================
# 1. DÉMARRAGE : session Spark + tables enregistrées comme vues SQL
# =============================================================================
spark = get_spark("Application_Concours")
for nom in ["kpi_annuel", "par_famille", "top_administrations", "par_mois",
            "par_jour", "par_duree_candidature", "importance_variables"]:
    spark.read.parquet(sp(chemin("gold") / nom)).createOrReplaceTempView(nom)
persister(spark.read.parquet(sp(chemin("silver")))).createOrReplaceTempView("silver")
spark.read.parquet(sp(chemin("bronze"))).createOrReplaceTempView("bronze")
modele = PipelineModel.load(sp(chemin("modele")))
metriques = json.loads(chemin("metriques").read_text(encoding="utf-8"))
print("Spark pret : vues gold / silver / bronze + modele MLlib charges")

app = Flask(__name__, static_folder=str(DOSSIER_STATIQUE), static_url_path="")


def sql(requete):
    """Exécute une requête Spark SQL et renvoie une liste de dictionnaires JSON."""
    lignes = [r.asDict() for r in spark.sql(requete).collect()]
    for ligne in lignes:
        for k, v in ligne.items():
            if isinstance(v, (date, datetime)):
                ligne[k] = v.isoformat()
    return lignes


# =============================================================================
# 2. ROUTES DE CONSULTATION (Spark SQL)
# =============================================================================
@app.route("/")
def accueil():
    return send_from_directory(DOSSIER_STATIQUE, "index.html")


@app.route("/api/resume")
def resume():
    global_ = sql("""SELECT COUNT(*) AS annonces, SUM(nb_postes) AS postes,
                            PERCENTILE_APPROX(nb_visites, 0.5) AS mediane_visites,
                            COUNT(DISTINCT administration) AS administrations,
                            MIN(annee) AS premiere_annee, MAX(annee) AS derniere_annee
                     FROM silver""")[0]
    par_annee = sql("""SELECT annee, SUM(annonces) AS annonces, SUM(postes) AS postes,
                              MAX(mediane_visites) AS mediane_visites
                       FROM kpi_annuel GROUP BY annee ORDER BY annee""")
    par_type = sql("""SELECT type_employeur, SUM(annonces) AS annonces
                      FROM kpi_annuel GROUP BY type_employeur ORDER BY annonces DESC""")
    return jsonify(globale=global_, par_annee=par_annee, par_type=par_type,
                   projet=CONFIG["projet"],
                   precision_modele=metriques["comparaison"]["GBT optimise (CV)"])


@app.route("/api/analyses")
def analyses():
    n = CONFIG["app"]["top_administrations"]
    return jsonify(
        familles=sql("SELECT * FROM par_famille ORDER BY annonces DESC"),
        mois=sql("SELECT * FROM par_mois ORDER BY mois"),
        jours=sql("SELECT * FROM par_jour ORDER BY jour_semaine"),
        durees=sql("SELECT * FROM par_duree_candidature ORDER BY duree"),
        administrations=sql(f"SELECT * FROM top_administrations ORDER BY annonces DESC LIMIT {n}"),
    )


@app.route("/api/flux")
def flux():
    # La zone bronze est relue à chaque appel : si le stream tourne, les
    # chiffres augmentent en direct dans l'interface.
    spark.catalog.refreshByPath(sp(chemin("bronze")))
    etat = sql("""SELECT COUNT(*) AS lignes, COUNT(DISTINCT fichier_source) AS fichiers,
                         MAX(ingestion_ts) AS derniere_ingestion
                  FROM bronze""")[0]
    derniers = sql("""SELECT fichier_source, COUNT(*) AS lignes, MAX(ingestion_ts) AS ts
                      FROM bronze GROUP BY fichier_source ORDER BY fichier_source DESC LIMIT 5""")
    return jsonify(etat=etat, derniers_fichiers=derniers)


@app.route("/api/annonces")
def annonces():
    return jsonify(sql("""SELECT administration, COALESCE(grade, nom_poste, corps) AS poste,
                                 famille_poste, nb_postes, nb_visites, date_publication,
                                 audience_forte
                          FROM silver ORDER BY ts_publication DESC LIMIT 8"""))


@app.route("/api/modele")
def page_modele():
    importance = sql("SELECT * FROM importance_variables ORDER BY importance DESC LIMIT 12")
    return jsonify(metriques=metriques, importance=importance)


@app.route("/api/options")
def options():
    admins = sql("""SELECT administration, FIRST(type_employeur) AS type_employeur,
                           FIRST(categorie_admin) AS categorie_admin,
                           FIRST(volume_admin) AS volume_admin
                    FROM silver GROUP BY administration
                    ORDER BY volume_admin DESC""")
    return jsonify(administrations=admins,
                   familles=list(CONFIG["preparation"]["familles_poste"]) + ["autre"])


# =============================================================================
# 3. PRÉDICTION (modèle MLlib) + RECOMMANDATIONS
# =============================================================================
def famille_depuis_intitule(texte):
    """Mêmes règles que l'étape 4 (config.yaml) : la 1re règle qui correspond."""
    for famille, regex in CONFIG["preparation"]["familles_poste"].items():
        if re.search(regex, texte):
            return famille
    return "autre"


def niveau_grade(texte):
    if re.search("premier|1er|1 er", texte):
        return 1.0
    m = re.search("([1-4]) ?[èe]me", texte)
    return float(m.group(1)) if m else None


def construire_ligne(f):
    """Transforme le formulaire en une ligne avec les mêmes variables que la zone silver."""
    texte = f["intitule"].strip().lower()
    jour = date.fromisoformat(f["date_publication"])
    grade = niveau_grade(texte)
    delai = f.get("delai_concours")
    return {
        "type_employeur": f["type_employeur"],
        "famille_poste": f.get("famille_poste") or famille_depuis_intitule(texte),
        "categorie_admin": f["categorie_admin"],
        "niveau_grade": grade,
        "duree_candidature": float(f["duree_candidature"]),
        "delai_concours": float(delai) if delai not in (None, "") else None,
        "log_postes": math.log(max(int(f["nb_postes"]), 1)),
        "mois": float(jour.month),
        "jour_semaine": float((jour.isoweekday() % 7) + 1),   # 1 = dimanche, comme Spark
        "heure": float(f["heure"]),
        "annee": float(jour.year),
        "longueur_intitule": float(len(texte)),
        "log_volume_admin": math.log(max(float(f["volume_admin"]), 1)),
        "concours_sans_date": 1.0 if delai in (None, "") else 0.0,
        "grade_absent": 1.0 if grade is None else 0.0,
    }


def probabilites(lignes):
    """Applique le PipelineModel Spark à plusieurs lignes ; renvoie P(audience forte)."""
    df = spark.createDataFrame(lignes, schema=COLONNES_MODELE)
    return [float(r["probability"][1]) for r in
            modele.transform(df).select("probability").collect()]


from pyspark.sql.types import StructType, StructField, StringType, DoubleType  # noqa: E402
_var = CONFIG["ml"]["variables"]
COLONNES_MODELE = StructType(
    [StructField(c, StringType()) for c in _var["categorielles"]]
    + [StructField(c, DoubleType()) for c in _var["a_imputer"] + _var["numeriques"]])


@app.route("/api/predire", methods=["POST"])
def predire():
    formulaire = request.get_json()
    base = construire_ligne(formulaire)

    # Scénarios « et si ? » : même annonce, autre jour ou autre durée de candidature
    jours, durees = list(range(1, 8)), [10, 15, 21, 30, 45]
    scenarios = ([base]
                 + [{**base, "jour_semaine": float(j)} for j in jours]
                 + [{**base, "duree_candidature": float(d)} for d in durees])
    probas = probabilites(scenarios)

    p_base = probas[0]
    p_jours = probas[1:1 + len(jours)]
    p_durees = probas[1 + len(jours):]
    meilleur_jour = max(range(len(jours)), key=lambda i: p_jours[i])
    meilleure_duree = max(range(len(durees)), key=lambda i: p_durees[i])

    return jsonify(
        probabilite=round(p_base, 4),
        audience_forte=p_base >= 0.5,
        famille_detectee=base["famille_poste"],
        par_jour=[{"jour": JOURS[j - 1], "probabilite": round(p, 4)} for j, p in zip(jours, p_jours)],
        par_duree=[{"duree": d, "probabilite": round(p, 4)} for d, p in zip(durees, p_durees)],
        conseil={"jour": JOURS[jours[meilleur_jour] - 1],
                 "gain_jour": round(p_jours[meilleur_jour] - p_base, 4),
                 "duree": durees[meilleure_duree],
                 "gain_duree": round(p_durees[meilleure_duree] - p_base, 4)},
    )


if __name__ == "__main__":
    hote, port = CONFIG["app"]["hote"], CONFIG["app"]["port"]
    print(f"\n>>> Ouvrir http://{hote}:{port}\n")
    app.run(host=hote, port=port, debug=False, threaded=False)
