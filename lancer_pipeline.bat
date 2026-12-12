@echo off
REM ======================================================================
REM  Pipeline complet, du telechargement au modele (a lancer depuis
REM  Anaconda Prompt, dans le dossier Projet).  Duree : quelques minutes.
REM ======================================================================
cd /d "%~dp0"
python scripts\00_verifier_environnement.py || goto :erreur
python scripts\01_collecte.py               || goto :erreur
python scripts\02_simulateur_flux.py --delai 0 || goto :erreur
python scripts\03_streaming.py --once --apercu || goto :erreur
python scripts\04_preparation_sparksql.py   || goto :erreur
python scripts\05_modele_mllib.py           || goto :erreur
echo.
echo Pipeline termine. Lancez maintenant lancer_application.bat
pause
exit /b 0
:erreur
echo.
echo Une etape a echoue : lisez le message ci-dessus.
pause
exit /b 1
