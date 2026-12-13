# Partie 4 — Orchestration (Airflow) et Visualisation (Streamlit)

**Hamid Zemrour** — Projet Big Data ISSE-05 « Suivi de flotte de véhicules »

Ma partie est la dernière du pipeline : elle planifie les traitements et rend les
résultats visibles. Pipeline complet : GPS simulés → MQTT → Kafka « positions »
→ Bronze → Hudi Silver/Gold → Spark SQL + KMeans → **Airflow → Streamlit**.

## Orchestration — `dags/`

- **`refresh_gold.py`** : DAG toutes les 2 minutes (`*/2 * * * *`), une seule
  exécution à la fois, 2 réessais, timeout 20 min. Appelle le service Spark
  batch qui recalcule les agrégats Gold et les zones KMeans depuis Silver.
- **`daily_report.py`** : DAG quotidien (`@daily`). Contrôle qualité d'abord
  (export Gold de moins de 15 minutes, distances cohérentes), puis rapport de
  conduite du jour déposé dans MinIO `reports/AAAA-MM-JJ.json`.

## Contrat de données (avec les parties 2 et 3)

Exports JSON Gold dans MinIO, bucket `fleet`, dossier `exports/` :

| Export | Contenu |
|---|---|
| `status.json` | Horodatage du dernier traitement Spark |
| `daily.json` | Par véhicule/jour : distance_km, samples, speeding_samples |
| `latest.json` | Dernière position de chaque véhicule |
| `incidents.json` | Excès de vitesse (> 80 km/h), sorties de zone |
| `zones.json` | Centres des zones d'arrêt KMeans |

## Visualisation — `dashboard/`

`dashboard.py` (Streamlit) lit les exports Gold dans MinIO, rafraîchissement
30 s : indicateurs clés, carte de la flotte, indicateurs quotidiens, derniers
incidents, zones d'arrêt KMeans, téléchargement du rapport CSV. Au démarrage,
avant le premier traitement Spark, il affiche un message d'attente au lieu de
planter.

## Démo légère — `dashboard/demo-legere/`

Sans Docker, pour PC 8 Go : exports Gold **simulés** au même format, dashboard
local, logique du rapport quotidien en Python pur.
`py -m pip install streamlit pandas` puis `DEMARRER_DEMO_LEGERE.bat`,
http://localhost:8501. Données simulées et étiquetées comme telles.

## Limites honnêtes

Données GPS simulées (zone de démonstration à Casablanca), seuil 80 km/h =
règle du projet. Lancement complet Docker à vérifier sur machine adaptée
(16 Go recommandés ; mode par étapes sur 8 Go).
