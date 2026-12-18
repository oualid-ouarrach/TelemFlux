# TelemFlux

**Big Data project (ISSE-05)** · Master’s in Embedded Systems · 2026–2027<br>
Faculty of Sciences, Ibn Zohr University, Agadir · Supervised by Prof. Yassine Oukdach

TelemFlux turns simulated GPS readings from four vehicles near Agadir into a daily fleet report. It flags speeding and detects when a vehicle leaves its assigned area.

| Team member and contribution | Screenshots (click to enlarge) |
| --- | --- |
| **Amine Messak** · [GPS ingestion](ingestion/bridge.py)<br>The [simulator](ingestion/simulator.py) sends GPS readings over MQTT. In the first test, the Python bridge sent four readings to Kafka unchanged and rejected malformed JSON and a negative speed. | [<img src="docs/images/previews/ingestion.png" width="320" alt="Kafka offsets 52 to 55 and the passing delivery check">](docs/images/04-end-to-end.png) |
| **Noureddine Ogad** · [Data lakehouse](lakehouse/bronze_to_silver.py)<br>MinIO keeps raw readings in Bronze. Spark removes duplicates and writes Apache Hudi tables for clean positions (Silver) and [daily summaries](lakehouse/persist_gold.py) (Gold). | [<img src="docs/images/previews/lakehouse.png" width="320" alt="Bronze, Silver and Gold folders in the MinIO fleet bucket">](docs/images/05-minio-lakehouse.webp) |
| **Oualid Ouarrach** · [Spark analytics](processing/gold_exports.py)<br>Spark flagged V002 at 95 km/h, above the 80 km/h demo limit. V004 started outside the zone, entered it, then left. That counted as one [zone exit](processing/geofence_transitions.py). | [<img src="docs/images/previews/incidents.png" width="320" alt="Separate flags for one zone exit and one speeding incident">](docs/images/08-daily-stats-incidents.webp) |
| **Hamid Zemrour** · [Airflow](dags/lakehouse_refresh.py) and [Streamlit](dashboard/dashboard.py)<br>Airflow runs five tasks in sequence. Streamlit reads the latest batch of JSON files to map vehicle positions, display alerts and export the daily report as CSV. | [<img src="docs/images/previews/dashboard.webp" width="320" alt="GPS positions around Agadir on the Streamlit map">](docs/images/06-dashboard.webp) |

**Integration test, 18 December 2026**<br>
Five more readings brought the total to nine. Spark detected two incidents and estimated 1.779 km of travel by adding the distances between consecutive GPS points.

[Reproduce the test](docs/integration-validation.md) · [Five successful Airflow tasks](docs/images/10-airflow-success.webp) · [Possible stop zones (KMeans)](docs/images/09-kmeans-clusters.webp)
