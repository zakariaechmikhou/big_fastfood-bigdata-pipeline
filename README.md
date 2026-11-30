# FastFood.ma — Pipeline Big Data avec Spark et Kafka

Projet du module **Écosystème Big Data 2** (5ᵉ année EMSI, 2026-2027).
Analyse des commandes de la plateforme fictive de livraison **FastFood.ma** (Casablanca, Rabat, Marrakech, Tanger) avec Apache Spark, Apache Kafka et un Data Lake MinIO.

**Jalon 1 (Parties 1 à 4)** : cluster, traitement batch (RDD), Spark SQL et graphes (GraphFrames).

## Architecture

```
producer.py ──► Kafka (topic "orders", 3 partitions, mode KRaft)
                     │
                     ▼
        Spark 3.5.3 standalone : 1 Master + 2 Workers (2 cœurs / 2 Go chacun)
        Driver PySpark : Jupyter Lab
                     │
                     ▼
        MinIO (S3) — bucket "lake"
          ├── bronze/       données brutes (JSON)
          ├── silver/       données nettoyées (Parquet, partitionné par ville)
          ├── gold/         indicateurs (Delta Lake, Jalon 2)
          └── checkpoints/
```

| Service | Rôle | URL |
|---|---|---|
| `spark-master` | Cluster Manager | http://localhost:8080 |
| `spark-worker-1`, `spark-worker-2` | Workers / Executors | http://localhost:8081, http://localhost:8082 |
| `jupyter` | Driver PySpark (notebooks) | http://localhost:8888 |
| Spark UI de l'application | Jobs, stages, DAG, SQL | http://localhost:4040 (pendant l'exécution) |
| `spark-history` | Spark UI des applications terminées | http://localhost:18080 |
| `minio` | Data Lake S3 | http://localhost:9001 (`minioadmin` / `minioadmin`) |
| `kafka` | Bus de messages | `localhost:9092` (hôte), `kafka:9092` (conteneurs) |

## Prérequis

- Docker Desktop (Docker Compose v2)
- 8 Go de RAM libres conseillés
- Git Bash (Windows) ou un terminal Linux/macOS

## Lancer le projet

```bash
# 1. Télécharger les jars S3A (connecteur MinIO, ~280 Mo, non versionnés dans Git)
bash docker/spark/download-jars.sh

# 2. Construire l'image Spark et démarrer tous les services
docker compose up -d --build

# 3. Vérifier : tous les services "Up", kafka-init et minio-init "Exited (0)"
docker compose ps -a
```

Au démarrage, `kafka-init` crée le topic `orders` (3 partitions) et `minio-init` crée le bucket `lake` avec les dossiers `bronze/`, `silver/`, `gold/` et `checkpoints/`.

Ouvrir ensuite **http://localhost:8888** et exécuter les notebooks **dans l'ordre** : chaque partie utilise les données produites par la précédente.

| Notebook | Contenu |
|---|---|
| [`partie1_cluster.ipynb`](notebooks/partie1_cluster.ipynb) | SparkSession sur le cluster, version, master, cœurs, tests MinIO et Kafka |
| [`partie2_rdd.ipynb`](notebooks/partie2_rdd.ipynb) | Génération de l'historique (50 000 événements) → Bronze ; CA et panier moyen par ville, top 5 restaurants, lineage, DAG |
| [`partie3_sparksql.ipynb`](notebooks/partie3_sparksql.ipynb) | Schéma explicite, DataFrame / SQL, jointure, UDF vs `when`, Parquet Silver partitionné, `explain(True)`, temps RDD vs DataFrame |
| [`partie4_graphes.ipynb`](notebooks/partie4_graphes.ipynb) | GraphFrames : degrés, PageRank, composantes connexes, motifs et recommandation, `aggregateMessages` |

Le package GraphFrames (`graphframes:graphframes:0.8.3-spark3.5-s_2.12`) est téléchargé automatiquement au premier lancement de la Partie 4.

## Commandes utiles

```bash
# Contenu du Data Lake
docker exec minio sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null && mc ls --recursive local/lake/"

# Topic Kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders

# Générer l'historique à la main (fait automatiquement par la Partie 2)
docker exec jupyter python3 /opt/fastfood/producer.py --mode file --n 50000 --output /data/orders_history.jsonl

# Flux temps réel (Jalon 2)
docker exec -it jupyter python3 /opt/fastfood/producer.py --mode kafka --bootstrap kafka:9092 --rate 20

# Arrêter (les données MinIO et Kafka sont conservées dans des volumes Docker)
docker compose down
# Tout supprimer, volumes compris
docker compose down -v
```

## Organisation du dépôt

```
.
├── docker-compose.yml          # Kafka, Spark (master, 2 workers, history), MinIO, Jupyter
├── docker/spark/
│   ├── Dockerfile              # image commune Spark 3.5.3 + Python + Jupyter
│   ├── spark-defaults.conf     # accès S3A à MinIO, event log
│   └── download-jars.sh        # téléchargement des jars hadoop-aws / aws-sdk
├── FastFood_files/
│   ├── producer.py             # générateur de commandes (fourni)
│   └── restaurants.json        # référentiel des 200 restaurants (fourni)
├── notebooks/                  # un notebook par partie
├── data/                       # fichiers générés (orders_history.jsonl non versionné)
└── rapport/                    # réponses théoriques par partie (base du rapport PDF)
```

## Choix techniques

- **Image Spark commune** au Master, aux Workers et à Jupyter : même version de Python pour le driver et les executors.
- **MinIO** : les images officielles `minio/minio` n'étant plus publiées sur Docker Hub, on utilise `bitnamilegacy/minio` (MinIO RELEASE.2025-04-22).
- **Kafka en mode KRaft** (sans ZooKeeper), avec deux listeners : `kafka:9092` pour les conteneurs, `localhost:9092` pour l'hôte.
- **Dédoublonnage** sur `(order_id, status)` dès la Partie 2 : le générateur injecte ~2 % de doublons qui fausseraient le chiffre d'affaires.
- **Spark History Server** : permet de consulter le DAG et les stages après la fin des notebooks.
