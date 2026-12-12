@echo off
REM Demarre le backend Spark + l'interface web, puis ouvre le navigateur.
cd /d "%~dp0"
start "" http://127.0.0.1:8000
python app\serveur.py
pause
