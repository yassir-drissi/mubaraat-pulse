# Mubaraat Pulse

**Le pouls des concours publics marocains : pipeline Big Data temps réel avec Apache Spark**

![CI](https://github.com/yassir-drissi/mubaraat-pulse/actions/workflows/ci.yml/badge.svg)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Données](https://img.shields.io/badge/données-data.gov.ma-0a7d3b)

> *Mubaraat* (مباريات) signifie « concours » en arabe.

Mini-projet du module **Processus décisionnel Big Data** (5e année IA & Data, EMSI Rabat),
encadré par Pr. Boubker Sbihi et Pr. Ghizlane Bouahouat.
Réalisé par **Yassir Drissi** et **Mustapha Alaoui Hamdaoui**.

---

## Problématique

Le portail emploi-public.ma publie chaque année des milliers d'annonces de concours.
**Quels facteurs rendent une annonce plus ou moins consultée, et peut-on prédire, avant sa publication,
si elle aura une audience forte ?**

L'objectif est d'aider une administration qui recrute à choisir **quand** publier et **combien de jours**
laisser pour candidater, et à repérer les annonces qui risquent de passer inaperçues.

## Données

Trois jeux « Concours – Statistiques portail emploi public » du ministère de la Réforme de l'Administration
(34 791 annonces, 2012-2025, 526 administrations) :

| Source | Annonces | Fiche data.gov.ma |
|---|---|---|
| Établissements publics | 27 388 | [lien](https://data.gov.ma/data/fr/dataset/concours-etablissements-publics-statistiques-portail-emploi-public_30_04_2025) |
| Services de l'État | 4 536 | [lien](https://data.gov.ma/data/fr/dataset/concours-services-de-l-etat-statistiques-portail-emploi-public_30-04-2025) |
| Collectivités territoriales | 2 867 | [lien](https://data.gov.ma/data/fr/dataset/concours-collectivites-territoriales-statistiques-portail-emploi-public_30_04_2025) |

## Architecture

```
data.gov.ma (API CKAN)
      │  01_collecte.py            XLSX -> CSV (data/raw, data/csv)
      ▼
Flux simulé                        02_simulateur_flux.py : 1 fichier par mois de publication
      │
      ▼
Spark Structured Streaming         03_streaming.py : readStream, micro-batchs, checkpoint
      │  ├─ zone BRONZE (Parquet, append)
      │  └─ KPI temps réel (agrégat, mode complete)
      ▼
Spark SQL                          04_preparation_sparksql.py : typage, qualité, variables, cible
      │  ├─ zone SILVER (annonces propres)
      │  └─ zone GOLD  (agrégats décisionnels)
      ▼
Spark MLlib                        05_modele_mllib.py : Pipeline, 3 modèles, CrossValidator
      │  └─ models/ (PipelineModel + métriques)
      ▼
Application                        app/serveur.py : backend Flask + Spark, interface web
```

## Résultats

| Modèle (test, 6 752 annonces jamais vues) | AUC | Accuracy | F1 |
|---|---|---|---|
| Régression logistique | 0,859 | 0,772 | 0,772 |
| Random Forest | 0,894 | 0,802 | 0,802 |
| Gradient-Boosted Trees | 0,915 | 0,832 | 0,832 |
| **GBT optimisé (validation croisée)** | **0,926** | **0,846** | **0,846** |
| GBT, contrôle temporel (appris ≤ 2022, testé 2023-2025) | 0,891 | 0,801 | 0,801 |

**Ce que les résultats disent au décideur**

- Le **métier** est le premier levier : les postes d'administrateur, de sécurité et justice, d'enseignant-chercheur
  et de technicien attirent nettement plus que la moyenne. Les postes de cadre/expert, médicaux et paramédicaux
  attirent beaucoup moins et demandent une diffusion renforcée.
- Laisser **au moins 16 jours** pour candidater : 41 % d'audience forte entre 11 et 15 jours, contre 53-54 % au-delà.
- Le calendrier joue un peu : janvier et le vendredi font mieux que mars, avril, novembre ou le mardi et le jeudi.

## Lancer le projet (Windows, Anaconda Prompt)

```bat
cd chemin\vers\mubaraat-pulse
pip install -r requirements.txt
python scripts\00_verifier_environnement.py
```

| Fichier | Rôle |
|---|---|
| `lancer_pipeline.bat` | exécute les étapes 1 à 5 (quelques minutes) |
| `demo_streaming.bat` | démo temps réel : ouvre Spark Streaming et le simulateur dans 2 fenêtres |
| `lancer_application.bat` | démarre le backend Spark et ouvre http://127.0.0.1:8000 |

Étape par étape, depuis le dossier du projet :

```bat
python scripts\01_collecte.py              :: ou --hors-ligne pour réutiliser data\raw
python scripts\02_simulateur_flux.py       :: terminal 1 : dépose 1 mois / seconde
python scripts\03_streaming.py             :: terminal 2 : ingestion en temps réel
python scripts\04_preparation_sparksql.py
python scripts\05_modele_mllib.py
python app\serveur.py
```

Le notebook commenté `notebook/Projet_Concours_Spark.ipynb` rejoue tout le pipeline et en explique chaque étape.

### Spark sous Windows

Spark a besoin de **Java 11 ou 17** et, pour écrire des fichiers, de **winutils.exe** :
1. télécharger `winutils.exe` et `hadoop.dll` (Hadoop 3.3) dans `C:\hadoop\bin` ;
2. définir les variables `HADOOP_HOME=C:\hadoop` et ajouter `%HADOOP_HOME%\bin` au `PATH` ;
3. relancer Anaconda Prompt, puis `python scripts\00_verifier_environnement.py`.

## Configuration : aucune valeur en dur

Tous les choix sont dans **`config.yaml`** : chemins, sources, réglages du flux, règles de familles de postes,
seuils de la cible, variables et hyperparamètres des modèles, port de l'application.
Pour changer un choix, on modifie ce fichier et on relance l'étape concernée.

## Intégration continue

À chaque push, GitHub Actions (`.github/workflows/ci.yml`) :
1. vérifie le style du code (ruff) ;
2. exécute **tout le pipeline Spark** sur un échantillon de 2 413 annonces (`tests/config_ci.yaml`) ;
3. lance 22 tests (règles métier, qualité des zones silver et gold, performance du modèle, routes de l'API) ;
4. publie les métriques du modèle comme artefact.

## Structure

```
├── config.yaml                 tous les paramètres
├── scripts/                    00 à 05 : une étape du pipeline par script
├── app/                        serveur.py (Flask + Spark) et static/ (interface)
├── notebook/                   notebook commenté et exécuté
├── tests/                      tests pytest + échantillon + configuration CI
├── data/raw/                   fichiers originaux de data.gov.ma
└── .github/workflows/ci.yml    intégration continue
```

## Limites

- Les visites sont un **cumul sans date**. La cible, comparée à la médiane du trimestre, corrige le biais
  d'exposition, mais pas parfaitement.
- Les analyses sont des **corrélations**, pas des causes.
- La famille de poste vient de règles textuelles (environ 12 % des annonces restent en « autre »).
- Le flux est simulé à partir de données historiques.
