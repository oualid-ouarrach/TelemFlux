"""Dashboard TelemFlux — partie 4 (orchestration et visualisation).

Lit les exports Gold produits par le reste du pipeline, sans service
supplémentaire :

- partie traitement : daily/latest/incidents/zones/status.json
  (processing/gold_exports.py, écrits par processing/run_pipeline.py) ;
- ou snapshot lakehouse : dashboard/data/gold_snapshot.json
  (lakehouse/export_gold.py).

Lancement :
    pip install -r dashboard/requirements.txt
    streamlit run dashboard/dashboard.py
Le dossier d'exports peut être forcé avec TELEMFLUX_EXPORTS_DIR.
"""

import pandas as pd
import streamlit as st

from gold_data import find_exports_dir, fleet_metrics, load_exports

st.set_page_config(page_title="TelemFlux • ISSE-05", layout="wide")
st.title("TelemFlux — Suivi de flotte")
st.caption("Projet ISSE-05 • Données GPS simulées • Exports Gold du pipeline Spark")


@st.fragment(run_every="30s")
def show():
    exports_dir = find_exports_dir()
    if exports_dir is None:
        st.info(
            "En attente du premier export Gold. Lance le pipeline de "
            "traitement (processing/run_pipeline.py) ou définis "
            "TELEMFLUX_EXPORTS_DIR vers le dossier des exports."
        )
        return
    try:
        data = load_exports(exports_dir)
    except (OSError, ValueError) as exc:
        st.warning(f"Exports illisibles dans {exports_dir} : {exc}")
        return

    status = data["status"]
    if status.get("updated_at"):
        st.caption(
            f"Dernier traitement : {status['updated_at']} • "
            f"Source : {data['source']} ({exports_dir})"
        )

    daily = pd.DataFrame(data["daily"])
    latest = pd.DataFrame(data["latest"])
    incidents = pd.DataFrame(data["incidents"])
    zones = pd.DataFrame(data["zones"])

    metrics = fleet_metrics(data)
    col_a, col_b, col_c = st.columns(3)
    col_a.metric("Véhicules", metrics["vehicles"])
    col_b.metric(
        "Distance échantillonnée (km)",
        metrics["distance_km"] if metrics["distance_km"] is not None else "—",
    )
    col_c.metric("Mesures en excès de vitesse", metrics["speeding_samples"])

    st.subheader("Positions actuelles")
    if len(latest) and {"latitude", "longitude"} <= set(latest.columns):
        st.map(latest, latitude="latitude", longitude="longitude")
        st.dataframe(latest, hide_index=True)
    else:
        st.info("Pas encore de position à afficher (source sans positions).")

    st.subheader("Indicateurs quotidiens")
    if len(daily):
        st.dataframe(daily, hide_index=True)
        st.download_button(
            "Télécharger le rapport CSV",
            daily.to_csv(index=False),
            "rapport_conduite.csv",
            "text/csv",
        )
    else:
        st.info("Aucun indicateur quotidien pour le moment.")

    st.subheader("Derniers incidents (200 mesures maximum)")
    if len(incidents):
        st.dataframe(incidents, hide_index=True)
    else:
        st.info("Aucun incident exporté.")

    st.subheader("Centres des zones d'arrêt — KMeans")
    if len(zones) and {"latitude", "longitude"} <= set(zones.columns):
        st.map(zones, latitude="latitude", longitude="longitude")
        st.dataframe(zones, hide_index=True)
    else:
        st.info("Pas encore assez de positions distinctes à l'arrêt pour le clustering.")


show()
