# Partie 1 — Mise en place du cluster et positionnement

## 1. Architecture déployée

Le cluster est déployé avec Docker Compose : un conteneur `kafka` (mode KRaft, topic `orders` à 3 partitions), un conteneur `minio` (bucket `lake`), un `spark-master`, deux `spark-worker` (2 cœurs et 2 Go chacun) et un conteneur `jupyter`. Les conteneurs Spark et Jupyter utilisent la même image (Spark 3.5.3, Java 17, Python 3), ce qui garantit la même version de Python côté driver et côté executors.

```
            ┌──────────── jupyter ─────────────┐
            │  DRIVER (notebook PySpark)       │
            │  SparkSession / SparkContext     │──── Spark UI :4040
            └──────────────┬───────────────────┘
                           │ 1. demande de ressources
                           ▼
            ┌──────── spark-master :7077 ──────┐
            │  CLUSTER MANAGER (standalone)    │──── Master UI :8080
            └──────┬──────────────────┬────────┘
       2. lancement│                  │
            ┌──────▼──────┐    ┌──────▼──────┐
            │ spark-worker-1    │ spark-worker-2
            │ EXECUTOR    │    │ EXECUTOR    │   3. tâches ⇄ driver
            │ 2 cœurs/1 Go│    │ 2 cœurs/1 Go│   4. lecture/écriture s3a://lake
            └─────────────┘    └─────────────┘
```

## 2. Rôle de chaque composant dans notre déploiement

- **Driver** (conteneur `jupyter`) : c'est le processus qui exécute notre programme PySpark. Il transforme le code (transformations sur RDD ou DataFrames) en un **DAG**, découpe ce DAG en *stages* puis en *tâches* (une par partition), envoie ces tâches aux executors, suit leur exécution et récupère les résultats des actions (`collect`, `count`…). Si le Driver s'arrête, l'application s'arrête.
- **SparkContext** (exposé par `spark.sparkContext`, créé par la `SparkSession`) : c'est le point d'entrée vers le cluster. À sa création, il se connecte au Cluster Manager (`spark://spark-master:7077`), réserve les executors et garde la configuration (accès S3A à MinIO, mémoire des executors…). Toutes les données distribuées (RDD, DataFrames) sont créées à travers lui.
- **Cluster Manager** (conteneur `spark-master`, mode *standalone*) : il connaît les ressources des Workers (2 × 2 cœurs, 2 × 2 Go) et les attribue aux applications. À la demande du Driver, il demande à chaque Worker de lancer un Executor. Il ne traite aucune donnée.
- **Executors** (un par conteneur `spark-worker`) : ce sont des processus JVM qui exécutent les tâches en parallèle (2 tâches à la fois chacun, une par cœur). Ils lisent et écrivent dans MinIO, gardent en mémoire les partitions mises en cache et renvoient leurs résultats au Driver. Dans notre cluster, `sc.defaultParallelism = 4`, soit 2 executors × 2 cœurs.

## 3. Deux limites de MapReduce/Hadoop corrigées par Spark

1. **Écritures disque entre chaque étape → calcul en mémoire.** Avec MapReduce, chaque job lit ses données depuis HDFS et y écrit ses résultats. Un traitement en plusieurs étapes enchaîne donc plusieurs jobs avec un aller-retour disque à chaque fois. Dans notre projet, les Parties 2 à 4 enchaînent filtre DELIVERED → CA par ville → panier moyen → jointure restaurants → graphe. Spark garde les résultats intermédiaires en mémoire (`cache`) et regroupe les transformations dans un seul DAG optimisé. Les algorithmes itératifs comme **PageRank** (10 itérations en Partie 4) en profitent le plus : avec MapReduce, il faudrait un job complet par itération.
2. **Batch seulement et API limitée → moteur unifié batch, SQL, graphes et streaming.** MapReduce ne sait faire que du traitement par lots, avec deux fonctions bas niveau (`map` et `reduce`). Pour le reste, il faut d'autres outils (Hive pour le SQL, Storm pour le temps réel, Giraph pour les graphes). FastFood.ma a besoin d'indicateurs **en temps réel** (commandes, CA et retards par ville) à partir du flux Kafka. Spark couvre tout le projet avec un seul moteur et un seul langage : Spark Core (Partie 2), Spark SQL avec l'optimiseur Catalyst (Partie 3), GraphFrames (Partie 4) et Structured Streaming connecté à Kafka (Parties 5 et 6), avec le même code DataFrame en batch et en streaming.
