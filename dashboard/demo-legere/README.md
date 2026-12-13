# TelemFlux ISSE-05 — Démo légère partie 4 (PC 8 Go)

Pour développer et présenter **ta partie 4** (orchestration + visualisation)
sans lancer les 12 services Docker du projet complet. Aucun Docker, Kafka,
Spark ni MinIO ici : juste Python + Streamlit, quelques centaines de Mo de RAM.

## Lancer sur ton PC (Windows)

1. Extraire ce dossier, ouvrir un terminal dedans.
2. Une seule fois : `py -m pip install streamlit pandas`
3. Générer les données : `py generate_data.py`
4. Rapport quotidien (logique du DAG, sans Airflow) : `py daily_report_local.py`
5. Dashboard : `py -m streamlit run dashboard_legere.py`
   puis ouvrir http://localhost:8501
6. Arrêter : Ctrl+C dans le terminal.

Ou double-cliquer `DEMARRER_DEMO_LEGERE.bat` (étapes 3 à 5).

## Ce que c'est, honnêtement

- `data/*.json` : exports **simulés**, mais au **même format** que les exports
  Gold réels (`daily`, `latest`, `incidents`, `zones`, `status`) produits par
  `jobs/analytics.py` dans le projet complet. Le jour où les parties 2 et 3
  produisent les vrais exports, le dashboard les lit sans changement de schéma.
- `dashboard_legere.py` : même affichage que `app/dashboard.py`, mais lecture
  locale au lieu de MinIO. Pour les captures de ta partie 4, c'est suffisant —
  précise en soutenance que ce sont des données simulées au format Gold.
- `daily_report_local.py` : la logique du DAG quotidien (contrôle qualité +
  rapport) en Python pur. Le vrai DAG Airflow est dans `dags/daily_report.py`,
  à montrer tel quel ; Airflow lui-même se lance séparément dans le projet
  complet quand tu veux le montrer.
- Les « zones d'arrêt » ici sont des centres simples de points lents, pas le
  vrai KMeans Spark du projet complet.
- Pour la démo complète en continu le jour de la soutenance : mode 8 Go par
  étapes sur ton PC, ou PC 16 Go d'un membre du groupe si possible.
