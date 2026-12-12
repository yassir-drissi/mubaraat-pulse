# -*- coding: utf-8 -*-
"""Tests de l'API de l'application (backend Spark), via le client de test Flask."""
import pytest


@pytest.fixture(scope="module")
def client():
    import serveur                      # démarre Spark et charge le modèle
    yield serveur.app.test_client()
    serveur.spark.stop()


@pytest.mark.parametrize("route", ["/api/resume", "/api/analyses", "/api/flux",
                                   "/api/annonces", "/api/modele", "/api/options"])
def test_routes_de_consultation(client, route):
    assert client.get(route).status_code == 200


def test_prediction(client):
    admin = client.get("/api/options").get_json()["administrations"][0]
    reponse = client.post("/api/predire", json={
        "intitule": "Ingénieur d'Etat 1er grade", "nb_postes": "3", "heure": "10",
        "date_publication": "2024-03-11", "duree_candidature": "15", "delai_concours": "30",
        "type_employeur": admin["type_employeur"], "categorie_admin": admin["categorie_admin"],
        "volume_admin": admin["volume_admin"]})
    assert reponse.status_code == 200
    resultat = reponse.get_json()
    assert 0 <= resultat["probabilite"] <= 1
    assert len(resultat["par_jour"]) == 7
