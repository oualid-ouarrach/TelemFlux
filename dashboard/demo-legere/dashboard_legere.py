"""Dashboard partie 4 en mode leger : lit data/*.json en local.
Meme affichage que app/dashboard.py du projet complet, sans MinIO/boto3.
Lancer : py -m streamlit run dashboard_legere.py
"""
import json
from pathlib import Path
import pandas as pd
import streamlit as st

DATA = Path(__file__).parent / "data"
st.set_page_config(page_title="FleetPulse - ISSE-05 (demo legere)", layout="wide")
st.title("FleetPulse - Suivi de flotte (demo legere partie 4)")
st.caption("Projet ISSE-05 - Donnees Gold SIMULEES au format reel - Zone autorisee : Casablanca")

def read(name):
    return json.loads((DATA / f"{name}.json").read_text(encoding="utf-8"))

try:
    status = read("status"); daily = pd.DataFrame(read("daily"))
    latest = pd.DataFrame(read("latest")); incidents = pd.DataFrame(read("incidents"))
    zones = pd.DataFrame(read("zones"))
except FileNotFoundError:
    st.error("Donnees absentes : lance d'abord  py generate_data.py"); st.stop()

st.caption(f"Dernier traitement (simule) : {status['updated_at']} - {status.get('source','')}")
distance = round(daily["distance_km"].sum(), 2) if "distance_km" in daily else 0
speeding = int(daily["speeding_samples"].sum()) if "speeding_samples" in daily else 0
a, b, c = st.columns(3)
a.metric("Vehicules", len(latest)); b.metric("Distance echantillonnee (km)", distance)
c.metric("Mesures en exces de vitesse", speeding)
if len(latest) and {"latitude", "longitude"} <= set(latest.columns):
    st.map(latest, latitude="latitude", longitude="longitude")
st.subheader("Indicateurs quotidiens"); st.dataframe(daily, hide_index=True)
st.subheader("Derniers incidents (200 mesures maximum)")
st.dataframe(incidents, hide_index=True)
st.subheader("Centres des zones d'arret")
if len(zones) and {"latitude", "longitude"} <= set(zones.columns):
    st.map(zones, latitude="latitude", longitude="longitude"); st.dataframe(zones)
st.download_button("Telecharger le rapport CSV", daily.to_csv(index=False),
                   "rapport_conduite.csv", "text/csv")
