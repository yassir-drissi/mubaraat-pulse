# -*- coding: utf-8 -*-
"""Tests rapides (sans Spark) : la configuration et les règles métier."""
import re

import pytest

from commun import CONFIG, COLONNES

REGLES = CONFIG["preparation"]["familles_poste"]


def famille(texte):
    """Même logique que le CASE WHEN SQL : la première règle qui correspond."""
    return next((f for f, regex in REGLES.items() if re.search(regex, texte)), "autre")


def test_config_complete():
    for section in ["chemins", "collecte", "spark", "streaming", "preparation", "ml", "app"]:
        assert section in CONFIG
    assert len(COLONNES) == 14
    assert 0 < CONFIG["ml"]["part_test"] < 1


def test_toutes_les_regex_compilent():
    for regles in (REGLES, CONFIG["preparation"]["categories_admin"]):
        for regex in regles.values():
            re.compile(regex)
            assert "'" not in regex, "une apostrophe casserait la requete SQL"


@pytest.mark.parametrize("texte, attendu", [
    ("maître de conférences grade a", "enseignant_chercheur"),
    ("technicien de 3ème grade", "technicien"),
    ("technicien de santé de premier grade", "paramedical"),   # l'ordre des règles compte
    ("ingénieur d'etat 1er grade", "ingenieur_architecte"),
    ("administrateur 2ème grade", "administrateur"),
    ("médecins premier grade", "medecin_pharmacien"),
    ("inspecteur de police", "securite_justice"),
    ("plombier", "autre"),
])
def test_familles_de_poste(texte, attendu):
    assert famille(texte) == attendu
