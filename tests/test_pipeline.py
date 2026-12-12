# -*- coding: utf-8 -*-
"""Tests des sorties du pipeline (à lancer APRÈS les scripts 02 à 05 sur l'échantillon)."""
import json

import pytest

from commun import CONFIG, chemin, sp, get_spark


@pytest.fixture(scope="module")
def spark():
    session = get_spark("Tests")
    yield session
    session.stop()


def test_streaming_a_tout_ingere(spark):
    bronze = spark.read.parquet(sp(chemin("bronze"))).count()
    source = sum(1 for _ in open(chemin("csv_fusion"), encoding="utf-8"))
    assert bronze > 0
    assert bronze <= source


def test_silver_propre(spark):
    silver = spark.read.parquet(sp(chemin("silver")))
    assert silver.count() > 0
    assert silver.filter("nb_visites IS NULL OR nb_postes <= 0").count() == 0
    assert silver.filter("date_limite_depot < date_publication").count() == 0


def test_cible_equilibree(spark):
    part = spark.read.parquet(sp(chemin("silver"))).selectExpr("AVG(audience_forte)").first()[0]
    assert 0.3 < part < 0.7, "la cible relative au trimestre doit etre proche de 50/50"


def test_tables_gold(spark):
    for nom in ["kpi_annuel", "par_famille", "par_mois", "par_jour", "par_duree_candidature"]:
        assert spark.read.parquet(sp(chemin("gold") / nom)).count() > 0


def test_modele_meilleur_que_le_hasard():
    metriques = json.loads(chemin("metriques").read_text(encoding="utf-8"))
    assert metriques["comparaison"]["GBT optimise (CV)"]["auc"] > 0.6
    assert set(metriques["meilleurs_parametres"]) == set(CONFIG["ml"]["validation_croisee"]["grille"])
