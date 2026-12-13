# -*- coding: utf-8 -*-
"""
ÉTAPE 4 : PRÉTRAITEMENT AVEC SPARK SQL
======================================
Entrée  : zone BRONZE (annonces ingérées par le stream, tout en texte)
Sorties : zone SILVER (1 ligne = 1 annonce propre + variables pour le ML)
          zone GOLD   (agrégats décisionnels lus par l'application)

Le traitement est une suite de requêtes SQL ; chacune crée une vue temporaire :
    bronze -> v_typee -> v_valide -> v_variables -> v_cible (= silver)

Les règles métier (familles de postes, catégories d'administration, seuils)
viennent de config.yaml : on les modifie là-bas, pas dans ce script.

    python scripts/04_preparation_sparksql.py
"""
import shutil

from commun import CONFIG, chemin, sp, get_spark, arreter, titre

conf = CONFIG["preparation"]
spark = get_spark("Etape4_SparkSQL")


def vue(nom, requete):
    """Exécute une requête SQL, l'enregistre comme vue temporaire, affiche sa taille."""
    df = spark.sql(requete)
    df.createOrReplaceTempView(nom)
    print(f"{nom:<13} {df.count():>6} lignes")
    return df


def case_regles(colonne, regles):
    """Construit un CASE WHEN SQL à partir d'un dictionnaire {valeur: regex}.
    La première règle qui correspond l'emporte ; sinon 'autre'."""
    lignes = [f"WHEN {colonne} RLIKE '{regex}' THEN '{valeur}'"
              for valeur, regex in regles.items()]
    return "CASE " + " ".join(lignes) + " ELSE 'autre' END"


spark.read.parquet(sp(chemin("bronze"))).createOrReplaceTempView("bronze")
titre("Construction des vues Spark SQL")
n_bronze = vue("bronze", "SELECT * FROM bronze").count()

# =============================================================================
# 1. TYPAGE ET NETTOYAGE DES TEXTES
#    TRIM + NULLIF : espaces retirés, chaîne vide -> NULL
#    CAST / TO_DATE : texte -> nombres et dates (valeur invalide -> NULL)
#    texte_poste : le grade s'il existe, sinon le nom du poste (en minuscules)
# =============================================================================
vue("v_typee", """
SELECT
    type_employeur,
    NULLIF(TRIM(administration), '')   AS administration,
    CAST(nb_postes  AS INT)            AS nb_postes,
    CAST(nb_visites AS INT)            AS nb_visites,
    NULLIF(TRIM(corps), '')            AS corps,
    NULLIF(TRIM(grade), '')            AS grade,
    NULLIF(TRIM(nom_poste), '')        AS nom_poste,
    LOWER(COALESCE(NULLIF(TRIM(grade), ''), NULLIF(TRIM(nom_poste), ''),
                   NULLIF(TRIM(corps), ''), ''))  AS texte_poste,
    TO_TIMESTAMP(date_publication)     AS ts_publication,
    TO_DATE(date_publication)          AS date_publication,
    TO_DATE(date_limite_depot)         AS date_limite_depot,
    TO_DATE(date_concours)             AS date_concours
FROM bronze
""")

# =============================================================================
# 2. CONTRÔLE QUALITÉ
#    Lignes retirées : visites ou date de publication absentes, postes <= 0,
#                      date limite AVANT la publication, doublons.
#    Une date de concours incohérente est seulement mise à NULL.
#    Doublons : ROW_NUMBER() garde une seule annonce par
#               (administration, poste, date de publication, nombre de postes).
# =============================================================================
vue("v_valide", """
SELECT type_employeur, administration, nb_postes, nb_visites, corps, grade,
       nom_poste, texte_poste, ts_publication, date_publication, date_limite_depot,
       CASE WHEN date_concours < date_publication
              OR date_concours < date_limite_depot THEN NULL
            ELSE date_concours END AS date_concours
FROM (
    SELECT t.*,
           ROW_NUMBER() OVER (PARTITION BY administration, texte_poste,
                                           ts_publication, nb_postes
                              ORDER BY nb_visites DESC) AS rang
    FROM v_typee t
    WHERE nb_visites IS NOT NULL
      AND ts_publication IS NOT NULL
      AND nb_postes > 0
      AND (date_limite_depot IS NULL OR date_limite_depot >= date_publication)
)
WHERE rang = 1
""")

# =============================================================================
# 3. VARIABLES (feature engineering en SQL)
# =============================================================================
vue("v_variables", f"""
SELECT v.*,
    {case_regles('texte_poste', conf['familles_poste'])}            AS famille_poste,
    {case_regles('LOWER(administration)', conf['categories_admin'])} AS categorie_admin,

    -- niveau de grade : "premier"/"1er" = 1, "2ème" = 2, ... (NULL si absent)
    CASE WHEN texte_poste RLIKE 'premier|1er|1 er' THEN 1
         ELSE CAST(REGEXP_EXTRACT(texte_poste, '([1-4]) ?[èe]me', 1) AS INT)
    END                                                AS niveau_grade,

    -- calendrier de publication
    YEAR(date_publication)                             AS annee,
    QUARTER(date_publication)                          AS trimestre,
    MONTH(date_publication)                            AS mois,
    DAYOFWEEK(date_publication)                        AS jour_semaine,  -- 1 = dimanche
    HOUR(ts_publication)                               AS heure,

    -- délais (en jours)
    DATEDIFF(date_limite_depot, date_publication)      AS duree_candidature,
    DATEDIFF(date_concours, date_publication)          AS delai_concours,
    CAST(date_concours IS NULL AS INT)                 AS concours_sans_date,

    -- taille de l'annonce et poids de l'administration
    LN(nb_postes)                                      AS log_postes,
    LENGTH(texte_poste)                                AS longueur_intitule,
    COUNT(*) OVER (PARTITION BY administration)        AS volume_admin,

    -- ancienneté par rapport à l'annonce la plus récente du jeu de données
    DATEDIFF(MAX(date_publication) OVER (), date_publication) AS age_jours
FROM v_valide v
""")

# =============================================================================
# 4. VARIABLE CIBLE
#    Biais d'exposition : une annonce de 2013 a eu des années pour être vue,
#    une annonce de 2025 quelques mois. On compare donc chaque annonce au seuil
#    de SA période (config : periode_reference, quantile_seuil).
#    audience_forte = 1 si ses visites dépassent ce seuil.
#    utilisable_ml = 0 pour les annonces trop récentes (pas assez de recul).
# =============================================================================
periode = ", ".join(conf["periode_reference"])
jointure = " AND ".join(f"v.{c} = s.{c}" for c in conf["periode_reference"])
silver = vue("v_cible", f"""
SELECT v.*,
       s.seuil_visites_periode,
       CAST(v.nb_visites > s.seuil_visites_periode AS INT)               AS audience_forte,
       CAST(v.age_jours >= {conf['age_minimum_jours']} AS INT)           AS utilisable_ml
FROM v_variables v
JOIN (SELECT {periode},
             PERCENTILE_APPROX(nb_visites, {conf['quantile_seuil']}) AS seuil_visites_periode
      FROM v_variables GROUP BY {periode}) s
  ON {jointure}
""")

shutil.rmtree(chemin("silver"), ignore_errors=True)
silver.write.mode("overwrite").parquet(sp(chemin("silver")))
n_silver = silver.count()
print(f"\nBronze {n_bronze} -> Silver {n_silver} annonces ({n_bronze - n_silver} retirees)")

# =============================================================================
# 5. AGRÉGATIONS DÉCISIONNELLES -> zone GOLD
# =============================================================================
bornes = conf["tranches_duree_candidature"]
tranches = ["WHEN duree_candidature IS NULL THEN '0. non renseignée'"]
precedent = 0
for i, borne in enumerate(bornes, 1):
    tranches.append(f"WHEN duree_candidature <= {borne} THEN '{i}. {precedent + 1}-{borne} j'")
    precedent = borne
tranches.append(f"ELSE '{len(bornes) + 1}. > {bornes[-1]} j'")
case_duree = "CASE " + " ".join(tranches) + " END"

# Indicateurs communs à toutes les tables gold
INDICATEURS = """COUNT(*) AS annonces, SUM(nb_postes) AS postes,
                 PERCENTILE_APPROX(nb_visites, 0.5) AS mediane_visites,
                 ROUND(AVG(audience_forte) * 100, 1) AS pct_audience_forte"""

AGREGATS = {
    # Évolution du recrutement public
    "kpi_annuel": f"""SELECT annee, type_employeur, {INDICATEURS}
                      FROM v_cible GROUP BY annee, type_employeur ORDER BY annee, type_employeur""",
    # Quels métiers recrutent et attirent le plus ?
    "par_famille": f"""SELECT famille_poste, {INDICATEURS}
                       FROM v_cible GROUP BY famille_poste ORDER BY annonces DESC""",
    # Quelles administrations publient le plus, avec quelle audience ?
    "top_administrations": f"""
        SELECT administration, type_employeur, categorie_admin, {INDICATEURS}
        FROM v_cible GROUP BY administration, type_employeur, categorie_admin
        HAVING COUNT(*) >= {conf['min_annonces_administration']}
        ORDER BY annonces DESC""",
    # Quand publier ?
    "par_mois": f"""SELECT mois, {INDICATEURS} FROM v_cible GROUP BY mois ORDER BY mois""",
    "par_jour": f"""SELECT jour_semaine,
                           ELEMENT_AT(ARRAY('dimanche','lundi','mardi','mercredi',
                                            'jeudi','vendredi','samedi'), jour_semaine) AS jour,
                           {INDICATEURS}
                    FROM v_cible GROUP BY jour_semaine ORDER BY jour_semaine""",
    # Combien de jours laisser pour candidater ?
    "par_duree_candidature": f"""SELECT {case_duree} AS duree, {INDICATEURS}
                                 FROM v_cible GROUP BY 1 ORDER BY 1""",
}

shutil.rmtree(chemin("gold"), ignore_errors=True)
for nom, requete in AGREGATS.items():
    table = spark.sql(requete)
    table.coalesce(1).write.mode("overwrite").parquet(sp(chemin("gold") / nom))
    titre(f"GOLD : {nom}")
    table.show(12, truncate=40)

arreter(spark)
