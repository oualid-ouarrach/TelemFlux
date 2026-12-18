# Partie 4 — Orchestration et visualisation (version compatible)

Cette version remplace la première livraison de la partie 4 (mergée
dans `main`, PR #4), qui lisait les exports Gold depuis MinIO
(bucket `fleet`, préfixe `exports/`) et déclenchait un service
`spark-batch` HTTP. Ces deux éléments n'existent pas dans le dépôt
de l'équipe : la partie traitement écrit des fichiers JSON locaux et
le lakehouse publie un snapshot JSON. La partie 4 est donc adaptée
aux contrats réels du dépôt, sans changer les indicateurs affichés.

## Contrat de données consommé

### Partie traitement (`feat/spark-processing`)

`processing/run_pipeline.py` écrit dans `<work-dir>/exports`
(défaut `/work/exports`) via `processing/gold_exports.py` :

| Fichier | Contenu |
|---|---|
| `daily.json` | `vehicle_id`, `day`, `distance_km`, `samples`, `avg_speed`, `max_speed`, `speeding_samples`, `outside_samples`, `zone_exits`, `incident_samples` |
| `latest.json` | dernière position par véhicule : `vehicle_id`, `timestamp`, `latitude`, `longitude`, `speed`, `outside_zone`, `speeding` |
| `incidents.json` | 200 dernières mesures en excès de vitesse ou sortie de zone |
| `zones.json` | centres KMeans des zones d'arrêt : `cluster_id`, `latitude`, `longitude`, `stop_count` |
| `status.json` | `updated_at` (UTC) du dernier traitement |

### Lakehouse (`feat/data-lakehouse`)

`lakehouse/export_gold.py` publie `dashboard/data/gold_snapshot.json`
(`schema_version: 1`). Le dashboard le convertit au même format
(`gps_records` -> `samples`, `avg_speed_kmh` -> `avg_speed`,
`above_threshold_records` -> `speeding_samples`). Positions,
incidents, zones et distance sont absents de ce snapshot : ils sont
affichés comme indisponibles, jamais remplacés par des zéros.

## Composants

- `dashboard/dashboard.py` — dashboard Streamlit (carte des
  positions, indicateurs quotidiens, incidents, zones d'arrêt,
  export CSV), rafraîchi toutes les 30 secondes.
- `dashboard/gold_data.py` — chargement des deux sources, sans
  dépendance externe, testé par `dashboard/test_gold_data.py`.
- `dags/refresh_gold.py` — DAG Airflow toutes les 2 minutes qui
  exécute `processing/run_pipeline.py`.
- `dags/daily_report.py` — DAG Airflow quotidien : contrôle qualité
  (fraîcheur <= 15 minutes, cohérence `daily`) et rapport de la
  journée précédente dans `reports/<AAAA-MM-JJ>.json`.

## Configuration

| Variable | Défaut | Rôle |
|---|---|---|
| `TELEMFLUX_EXPORTS_DIR` | `<work-dir>/exports` | dossier des exports Gold |
| `TELEMFLUX_WORK_DIR` | `/work` | dossier de travail du pipeline |
| `TELEMFLUX_REPORTS_DIR` | `reports/` à côté des exports | rapports quotidiens |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | broker du `compose.yaml` |
| `KAFKA_TOPIC` | `positions` | topic d'ingestion |

## Lancement

```bash
pip install -r dashboard/requirements.txt
TELEMFLUX_EXPORTS_DIR=/work/exports streamlit run dashboard/dashboard.py
python -m unittest dashboard.test_gold_data
```

Les DAG supposent Airflow installé et le dépôt accessible depuis le
worker ; ils n'ajoutent aucun service au `compose.yaml` de l'équipe.
