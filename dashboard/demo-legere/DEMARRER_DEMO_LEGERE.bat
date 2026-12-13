@echo off
cd /d %~dp0
py generate_data.py
py daily_report_local.py
py -m streamlit run dashboard_legere.py
pause
