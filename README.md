# Real-time lakehouse pipeline — FastFood.ma

Projet **Écosystème Big Data 2** (EMSI, 5IASD, 2026–2027) — binôme : **Zineb Azoulay** et **Hiba Berni**.
Pipeline de données pour **FastFood.ma**, plateforme fictive de livraison de repas
(Casablanca, Rabat, Marrakech, Tanger) : ingestion des commandes, traitement avec Apache Spark,
stockage dans un data lake MinIO en couches Bronze / Silver / Gold.

> État : **Jalon 1** (Parties 1–3, batch) et **Jalon 2** (Parties 4–6 : Structured Streaming,
> pipeline de production avec Delta Lake, GraphFrames et GraphX) terminés.
> Rapport final : `rapport/rapport_final.pdf`.

---

## Architecture

```
producer.py --mode kafka ──► Kafka (topic orders, 3 partitions) ──► Spark Structured Streaming ──► MinIO bronze / silver / gold   (Jalon 2)
producer.py --mode file  ──► orders_history.jsonl ──► MinIO bronze ──► Spark (RDD / DataFrame) ──► MinIO silver                    (Jalon 1)
MinIO silver ──► GraphFrames (PySpark) + GraphX (Scala) ──► MinIO gold/graph_analysis                                              (Jalon 2)
```

| Service | Conteneur | Rôle | URL (machine locale) |
|---|---|---|---|
| Spark Master | `ff-spark-master` | Cluster manager (standalone) | http://localhost:8080 |
| Spark Workers ×2 | `ff-spark-worker-1/2` | Executors (2 cœurs, 1 Go chacun) | http://localhost:8081, :8082 |
| Jupyter | `ff-jupyter` | Driver Spark (notebooks PySpark) | http://localhost:8888 — Spark UI : http://localhost:4040 |
| MinIO | `ff-minio` | Data lake S3 (bucket `lake`) | Console : http://localhost:9001 — API : :9000 |
| Kafka | `ff-kafka` | Bus de messages (KRaft) | `localhost:9094` (hôte), `kafka:9092` (conteneurs) |

Organisation du bucket :

```
lake/
  bronze/history/orders_history.jsonl              historique brut (Partie 2)
  bronze/orders_raw/                               flux Kafka brut, JSON (Partie 4)
  silver/orders_history/city=.../                  historique nettoyé, Parquet (Partie 3)
  silver/orders_clean/city=.../event_date=.../     flux nettoyé + enrichi, Parquet (Partie 5)
  gold/kpi_city_10min/                             KPI fenêtre de 10 min, Delta Lake (Partie 5)
  gold/graph_analysis/                             sommets, arêtes, degrés, motifs, PageRank (Partie 6)
  checkpoints/                                     checkpoints Structured Streaming (Parties 4–5)
```

## Versions

| Composant | Version |
|---|---|
| Apache Spark / PySpark | 3.5.5 (Scala 2.12, Hadoop 3.3.4) |
| Python | 3.12 |
| Java | OpenJDK 17 |
| Kafka | 4.1.2 (`apache/kafka`, mode KRaft, sans ZooKeeper) |
| MinIO | `pgsty/minio` (build communautaire, console « SILO ») |
| Connecteur S3 | `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262 (intégrés à l'image) |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12` 3.5.5 + `kafka-clients` 3.4.1 + `commons-pool2` 2.11.1 |
| Delta Lake | `delta-spark_2.12` 3.2.1 + `delta-storage` 3.2.1 (ligne 3.2 = Spark 3.5) ; pip `delta-spark==3.2.1` |
| GraphFrames | `graphframes-0.8.4-spark3.5-s_2.12` (jar Spark Packages, module Python inclus, ajouté au `PYTHONPATH`) |
| GraphX / Scala | GraphX 3.5.5, Scala 2.12.18 (fournis par Spark, script lancé avec `spark-shell`) |
| Python (image) | `kafka-python` (producteur), `matplotlib` + `networkx` (visualisation), `setuptools` (shim `distutils` pour `pyspark.ml` en Python 3.12) |
| Docker / Compose | Docker 29, Compose v5 |

## Lancement (Windows, PowerShell)

Prérequis : Docker Desktop démarré (~6 Go de RAM alloués à Docker suffisent).

```powershell
# 1. Construire l'image Spark et démarrer la stack
docker compose up -d --build

# 2. Vérifier : http://localhost:8080 doit afficher "Alive Workers: 2"

# 3. Créer le topic Kafka (3 partitions)
docker exec ff-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --create --if-not-exists --topic orders --partitions 3 --replication-factor 1

# 4. Créer le bucket MinIO
docker run --rm --network fastfood-pipeline_default `
  -e MC_HOST_local=http://minioadmin:minioadmin123@minio:9000 pgsty/mc:latest mb --ignore-existing local/lake

# 5. Générer les données (dans le conteneur Jupyter : même Python que Spark)
docker exec -w /workspace ff-jupyter python scripts/generate_restaurants.py --out data/restaurants.json
docker exec -w /workspace ff-jupyter python scripts/producer.py --mode file --n 50000 --out data/orders_history.jsonl

# 6. Copier l'historique dans la couche Bronze
docker run --rm --network fastfood-pipeline_default `
  -e MC_HOST_local=http://minioadmin:minioadmin123@minio:9000 `
  -v "${PWD}/data:/data:ro" pgsty/mc:latest cp /data/orders_history.jsonl local/lake/bronze/history/

# 7. Ouvrir http://localhost:8888 et exécuter les notebooks 01 à 03 dans l'ordre
```

### Jalon 2 (Parties 4 à 6)

Tous les jobs tournent dans le conteneur `ff-jupyter` (driver Spark) ; les scripts `.sh` écrivent leurs sorties dans `logs/` (créé à l'exécution).
Le producteur accélère le temps (`--speed 12` : 1 s réelle = 12 s d'`event_time`) pour voir les fenêtres se fermer.

```powershell
# Vérifier que Kafka, Delta et GraphFrames se chargent sur le cluster
docker exec -w /workspace/scripts ff-jupyter spark-submit check_deps.py

# Partie 4 : lancer le job streaming, puis le producteur dans un 2e terminal
docker exec -w /workspace/scripts ff-jupyter spark-submit part4_streaming.py --duration 300
docker exec -w /workspace ff-jupyter python scripts/producer.py --mode kafka --rate 20 --speed 12 --duration 285

# Partie 5 : pipeline + test d'arrêt / redémarrage (Git Bash, ~10 min) puis vérifications
bash scripts/run_part5_restart_test.sh

# Partie 6 : GraphFrames (notebook exécuté), puis GraphX en Scala
docker exec -w /workspace ff-jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/06_graphframes.ipynb
bash scripts/run_part6_graphx.sh
```

Vérifier le contenu du lac :

```powershell
docker run --rm --network fastfood-pipeline_default `
  -e MC_HOST_local=http://minioadmin:minioadmin123@minio:9000 pgsty/mc:latest ls --recursive local/lake/
```

Arrêter la stack (les volumes Kafka et MinIO sont conservés) : `docker compose down`.

## Contenu du dépôt

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka, Spark master + 2 workers, MinIO, Jupyter |
| `docker/spark/Dockerfile` | Image unique Spark + Jupyter (PySpark 3.5.5 + connecteur S3A) |
| `scripts/generate_restaurants.py` | Référentiel `restaurants.json` (200 restaurants, graine fixe) |
| `scripts/producer.py` | Générateur de commandes (`--mode file`) : cycle de vie, ~5 % d'événements en retard, ~2 % de doublons |
| `data/restaurants.json` | Référentiel restaurants (versionné) |
| `notebooks/01_cluster.ipynb` | Partie 1 — SparkSession sur le cluster standalone |
| `notebooks/02_rdd.ipynb` | Partie 2 — RDD : CA et panier moyen par ville, top 5, lineage, DAG |
| `notebooks/03_dataframes.ipynb` | Partie 3 — DataFrame/SQL, jointure, UDF, Parquet Silver, `explain`, comparaison RDD/DataFrame |
| `scripts/common.py` | SparkSession partagée (cluster, MinIO, Delta) + schémas |
| `scripts/check_deps.py` | Test de chargement Kafka / Delta / GraphFrames |
| `scripts/part4_streaming.py` | Partie 4 — Kafka → console (append / complete), Bronze JSON, watermark + événements en retard |
| `scripts/part5_pipeline.py` | Partie 5 — dédoublonnage, jointure stream-static, Silver Parquet, fenêtres tumbling / sliding / session, Gold Delta |
| `scripts/part5_checks.py` | Partie 5 — offsets du checkpoint, comptages avant/après, réconciliation Kafka → Silver, `DESCRIBE HISTORY` |
| `scripts/run_part5_restart_test.sh` | Partie 5 — scénario arrêt 2 min / redémarrage + `kafka-consumer-groups.sh` |
| `notebooks/06_graphframes.ipynb` | Partie 6 — graphe GraphFrames : degrés, motifs `find()`, concentrations, export, visualisation |
| `scripts/part6_graphx.scala` | Partie 6 — GraphX (Scala) : `VertexId`, degrés, `connectedComponents`, `pageRank`, comparaison |
| `rapport/rapport_final.pdf` | Rapport final (Parties 1 à 6, 9 pages) |

`data/orders_history.jsonl` n'est pas versionné : il se régénère à l'identique (étape 5, graine fixe).

## Choix techniques

- **Une seule image pour le driver et les executors** : PySpark exige la même version de Python
  côté driver (Jupyter) et côté executors (workers).
- **Image construite sur `python:3.12-slim-bookworm`** + Java 17 + JupyterLab, avec PySpark **3.5.5**,
  version exigée par le sujet.
- **MinIO via `pgsty/minio`** : les images officielles `minio/minio` ne sont plus publiées
  (retirées de Docker Hub et quay.io en 2025). `pgsty/minio` est le build communautaire maintenu par
  le projet Pigsty (même serveur et même API S3 ; console renommée « SILO »).
- **Connecteur S3A intégré à l'image** plutôt que `spark.jars.packages` : pas de re-téléchargement
  (~280 Mo) à chaque redémarrage.
- **Conteneurs préfixés `ff-`** pour éviter les conflits de noms avec d'autres projets Docker.
- **Ports liés à `127.0.0.1`** et identifiants par défaut : environnement de TP local uniquement.
- **`.gitattributes` (`eol=lf`)** : fichiers exécutés dans des conteneurs Linux.
