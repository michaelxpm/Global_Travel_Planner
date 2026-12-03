@echo off
title Global Rail & Live Radar 3D GIS Server
cd /d "%~dp0"
echo Starting Global Rail 3D GIS + Live Radar Server on http://localhost:8000 ...
start "" http://localhost:8000/
python server.py
pause
