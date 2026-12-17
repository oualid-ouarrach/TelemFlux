# Dashboard TelemFlux (partie 4)

Visualisation des exports Gold du pipeline : positions actuelles,
indicateurs quotidiens par véhicule, derniers incidents et zones
d'arrêt (KMeans).

## Sources de données compatibles

1. **Partie traitement** — `daily.json`, `latest.json`, `incidents.json`,
   `zones.json`, `status.json` écrits par
   `processing/gold_exports.py` (`write_gold_exports`), via
   `processing/run_pipeline.py --work-dir <dossier>` (exports dans
   `<dossier>/exports`).
2. **Lakehouse** — `dashboard/data/gold_snapshot.json`
   (`schema_version: 1`) publié par `lakehouse/export_gold.py`.
   Ce snapshot ne contient ni positions, ni incidents, ni zones, ni
   distance : le dashboard affiche alors uniquement les indicateurs
   quotidiens, sans inventer les valeurs absentes.

## Lancement

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/dashboard.py
```

Le dossier d'exports est cherché dans cet ordre :
`TELEMFLUX_EXPORTS_DIR`, `dashboard/data/`, `exports/`,
`processing/exports/`, `/work/exports`. Exemple :

```bash
TELEMFLUX_EXPORTS_DIR=/work/exports streamlit run dashboard/dashboard.py
```

## Tests

```bash
python -m unittest dashboard.test_gold_data
```
