@echo off
REM ======================================================================
REM  Demo "temps reel" : ouvre 2 fenetres
REM   1) Spark Structured Streaming qui surveille data\stream\incoming
REM   2) le simulateur qui y depose un mois d'annonces par seconde
REM  Puis ouvrez l'application : le panneau "Flux en direct" se met a jour.
REM ======================================================================
cd /d "%~dp0"
start "Spark Streaming" cmd /k python scripts\03_streaming.py
timeout /t 25 /nobreak >nul
start "Simulateur de flux" cmd /k python scripts\02_simulateur_flux.py
