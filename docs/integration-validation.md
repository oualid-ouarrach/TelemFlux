# Validation de l'intégration TelemFlux

ISSE-05 — Big Data, Master 2 Systèmes Embarqués

## Chaîne testée

GPS simulé → MQTT → Kafka → MinIO (Bronze) → Spark et Hudi (Silver et Gold) → exports JSON → Streamlit.

Le DAG `lakehouse_refresh` enchaîne le transfert Kafka vers Bronze, le nettoyage Silver, les statistiques Gold, le calcul des distances et les exports du dashboard. Les DAGs initiaux de la partie orchestration restent dans le dépôt.

## Environnement du test

- Windows PowerShell et Docker Desktop, conteneurs Linux.
- Kafka 3.9.1, Mosquitto 2.0.22, MinIO.
- Image Spark locale `local-pyspark:3.5.1` : Spark 3.5.1, Python 3.11, Java 17, Scala 2.12 et Hadoop 3.3.4.
- Hudi 1.2.0, Airflow 2.11.0, Streamlit 1.68.0.
- Date des mesures simulées : 9 décembre 2026 (UTC).
- Exécution du test d'intégration : 18 décembre 2026.

## Résultats

L'ingestion MQTT/Kafka a d'abord été testée avec quatre observations valides et deux messages invalides. Cinq mesures valides ont ensuite été ajoutées. Le rejeu du connecteur Kafka/Bronze n'a pas créé de nouveaux objets pour les offsets déjà validés.

| Indicateur | Résultat observé |
|---|---:|
| Mesures GPS retenues | 9 |
| Mesures invalides dans le lot Bronze testé | 0 |
| Véhicules | 4 |
| Distance GPS cumulée | 1,779 km |
| Mesures au-dessus de 80 km/h | 1 |
| Mesures hors zone | 2 |
| Transitions de sortie de zone | 1 |
| Alertes exportées | 2 |
| Clusters KMeans | 2 |
| Tâches Airflow réussies | 5/5 |

V002 a dépassé le seuil à 95 km/h puis est revenu à 80 km/h, ce qui ne constitue pas un dépassement selon la règle stricte. V004 a une position initiale hors zone, une position à l'intérieur puis une sortie détectée. Les deux alertes correspondent au dépassement de vitesse et à la transition de sortie.

Le test Airflow a réutilisé les neuf mesures existantes. La première tâche n'a donc enregistré aucun nouveau message Kafka (les offsets étaient déjà consommés). Les cinq tâches se sont terminées avec l'état `success`.

## Reproduction du test Airflow

Depuis la racine du dépôt, avec Kafka et MinIO démarrés, les données de démonstration disponibles et les identifiants MinIO chargés dans le terminal (voir [ingestion](ingestion.md) et [lakehouse](../lakehouse/README.md)).

L'image Spark locale doit être disponible. Les volumes Ivy et Airflow sont réutilisés entre les exécutions. La première installation des dépendances nécessite une connexion Internet ; ce mode est prévu pour la démonstration locale, pas pour un déploiement en production.

### Installation initiale

```powershell
docker run --rm --pull=never --user 0:0 `
  -v telemflux-airflow-venv:/opt/airflow-venv `
  -v telemflux-pip-cache:/tmp/pip-cache `
  -v "${PWD}:/app:ro" `
  -e PIP_CACHE_DIR=/tmp/pip-cache `
  --entrypoint sh local-pyspark:3.5.1 `
  -c 'python -m venv /opt/airflow-venv && /opt/airflow-venv/bin/pip install apache-airflow==2.11.0 --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt && /opt/airflow-venv/bin/pip install apache-airflow==2.11.0 kafka-python==2.2.15 -r /app/lakehouse/requirements.txt && /opt/airflow-venv/bin/pip check'

docker run --rm --pull=never --user 0:0 `
  -v telemflux-airflow-venv:/opt/airflow-venv `
  -v telemflux-airflow-home:/opt/airflow `
  -e AIRFLOW_HOME=/opt/airflow `
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False `
  --entrypoint /opt/airflow-venv/bin/airflow `
  local-pyspark:3.5.1 db migrate
```

Ne pas publier les identifiants, les mots de passe ou les exports générés. Dans le terminal courant, utiliser les identifiants du conteneur MinIO existant si nécessaire :

```powershell
$env:AWS_ACCESS_KEY_ID = Read-Host "MinIO username"
$password = Read-Host "MinIO password" -AsSecureString
$env:AWS_SECRET_ACCESS_KEY = [System.Net.NetworkCredential]::new('', $password).Password
Remove-Variable password
```

### Exécuter le DAG de démonstration

La date de traitement est définie explicitement pour le test historique. En fonctionnement planifié, le DAG utilise le début de l'intervalle journalier si `TELEMFLUX_DAY` n'est pas défini.

```powershell
New-Item -ItemType Directory -Force dashboard/data | Out-Null

docker run --rm --pull=never --user 0:0 `
  --network=name=telemflux-net `
  --network=name=telemflux_default `
  -e AWS_ACCESS_KEY_ID `
  -e AWS_SECRET_ACCESS_KEY `
  -e AIRFLOW_HOME=/opt/airflow `
  -e AIRFLOW__CORE__DAGS_FOLDER=/app/dags `
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False `
  -e KAFKA_TOPIC=positions-e2e-20261214005245 `
  -e TELEMFLUX_DAY=2026-12-09 `
  -v telemflux-airflow-venv:/opt/airflow-venv `
  -v telemflux-airflow-home:/opt/airflow `
  -v telemflux-spark-ivy:/tmp/spark-ivy `
  -v "${PWD}:/app:ro" `
  -v "${PWD}/dashboard/data:/dashboard-data" `
  --entrypoint /opt/airflow-venv/bin/airflow `
  local-pyspark:3.5.1 `
  dags test lakehouse_refresh 2026-12-10T00:00:00+00:00
```

Lancer ensuite le dashboard avec l'environnement Python local où les dépendances de `dashboard/requirements.txt` sont installées :

```powershell
$env:TELEMFLUX_EXPORTS_DIR = "$PWD\dashboard\data"
.\.venv\Scripts\python.exe -m streamlit run dashboard/dashboard.py --server.address 127.0.0.1
```

## Captures

- [Stockage MinIO et couches Bronze/Silver/Gold](images/05-minio-lakehouse.webp)
- [Dashboard et indicateurs](images/06-dashboard.webp)
- [Dernières positions et geofencing](images/07-vehicle-positions.webp)
- [Indicateurs journaliers et alertes](images/08-daily-stats-incidents.webp)
- [Centres des zones d'arrêt](images/09-kmeans-clusters.webp)
- [États des cinq tâches Airflow](images/10-airflow-success.webp)

## Limites

Le GPS est simulé. Le suivi via Kafka et Spark Structured Streaming a été validé séparément ; le dashboard intégré au Lakehouse présente un instantané traité par lot, et non un suivi continu validé en production. Le DAG intégré a été exécuté avec `dags test` ; le scheduler n'a pas été testé en continu. La distance correspond aux segments GPS observés, pas à une distance routière mesurée. Le seuil de 80 km/h est un paramètre de démonstration. Les clusters regroupent les observations à faible vitesse et ne prouvent pas, à eux seuls, l'existence d'arrêts prolongés.
