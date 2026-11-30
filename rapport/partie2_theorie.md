# Partie 2 — Traitement batch avec SparkCore (RDD)

## 1. Données

`producer.py --mode file --n 50000` a généré 50 000 événements couvrant la période du 09/11/2026 au 16/11/2026, soit 16 693 commandes. Le fichier `orders_history.jsonl` (12,1 Mo) a été copié dans `s3a://lake/bronze/history/`. Le générateur a injecté **1 038 doublons** (même `order_id` et même `status`). Nous les retirons avec un `reduceByKey` sur la clé `(order_id, status)` avant tout calcul : sans cela, une commande livrée en double compterait deux fois dans le chiffre d'affaires. Après dédoublonnage, il reste 48 962 événements, dont **15 354 commandes livrées**.

## 2. Résultats

| Ville | CA (MAD) | Commandes livrées | Panier moyen (MAD) |
|---|---:|---:|---:|
| Casablanca | 1 001 411,50 | 6 772 | 147,88 |
| Rabat | 542 624,00 | 3 533 | 153,59 |
| Marrakech | 407 148,00 | 2 805 | 145,15 |
| Tanger | 338 924,50 | 2 244 | 151,04 |

Le panier moyen est calculé **en un seul passage** avec `aggregateByKey((0.0, 0), seqOp, combOp)`. Chaque partition accumule un couple `(somme, nombre)` par ville (`seqOp`), puis les couples des différentes partitions sont fusionnés après le shuffle (`combOp`).

**Top 5 des restaurants** (commandes livrées, `takeOrdered(5, key=-n)`) :

| # | Restaurant | Ville | Catégorie | Livrées |
|---|---|---|---|---:|
| 1 | R-157 Brothers Burger - Belvédère | Casablanca | burger | 572 |
| 2 | R-188 Smash Big - Agdal | Rabat | burger | 357 |
| 3 | R-013 Rôtisserie Golden - Guéliz | Marrakech | poulet | 282 |
| 4 | R-147 Royal Tacos - Akkari | Rabat | tacos | 245 |
| 5 | R-012 Pizza Napoli - Bourgogne | Casablanca | pizza | 243 |

## 3. Transformations et actions

- **Transformations (lazy)** : `textFile`, `map`, `filter`, `values`, `mapValues` (*narrow*) ; `reduceByKey`, `aggregateByKey` (*wide*, avec shuffle). Elles ne calculent rien : elles enrichissent seulement le graphe de lineage.
- **Actions** : `count`, `collect`, `take`, `takeOrdered`. Chaque action déclenche un *job*. Le DAGScheduler découpe alors le lineage en stages, puis en tâches (une par partition).

## 4. DAG, stages et shuffle

*(Insérer ici la capture Spark UI → Jobs → job « CA par ville » → DAG Visualization.)*

Le job « CA par ville » relancé depuis le fichier comporte **3 stages de 4 tâches** (4 partitions, une par cœur) :

1. **Stage 1** : `textFile` → `map(json.loads)` → `map((order_id, status), e)`, puis écriture des fichiers de shuffle (*shuffle write*) du `reduceByKey` de dédoublonnage.
2. **Stage 2** : lecture du shuffle → `values` → `filter(DELIVERED)` → `map((city, amount))`, puis *shuffle write* du `reduceByKey(add)`.
3. **Stage 3** : lecture du shuffle → somme finale par ville → `collect` vers le Driver.

Une nouvelle frontière de stage apparaît à chaque transformation *wide*. Dans `toDebugString()`, chaque décalage `+-` correspond à un `ShuffledRDD`.

**Le shuffle provoqué par `reduceByKey`.** Les montants d'une même ville sont répartis sur les 4 partitions d'entrée. Pour les additionner, il faut regrouper toutes les valeurs d'une même clé sur une même partition. Chaque tâche du stage précédent fait d'abord une **pré-agrégation locale** (*map-side combine* : une somme partielle par ville et par partition). Elle répartit ensuite ses résultats par `hash(clé) % nbPartitions` dans des fichiers de shuffle sur disque. Les tâches du stage suivant récupèrent ces blocs à travers le réseau, depuis les deux executors, et les fusionnent. Le shuffle est l'opération la plus coûteuse (disque, sérialisation, réseau) et oblige à attendre la fin du stage précédent. Grâce au *map-side combine*, `reduceByKey` n'envoie que 4 valeurs par partition (une par ville) au lieu de milliers de montants, contrairement à `groupByKey`.

## 5. Le lineage et la tolérance aux pannes

Un RDD est **immuable** et connaît sa recette de fabrication : son RDD parent et la fonction appliquée. C'est ce qu'affiche `toDebugString()`. Spark n'a donc pas besoin de répliquer les données intermédiaires. Si un executor tombe, par exemple si `spark-worker-2` s'arrête, les partitions qu'il gardait en mémoire sont perdues. Le Driver recalcule alors **uniquement ces partitions** sur l'executor restant, en rejouant leur lineage depuis la source (fichier rejouable sur MinIO) ou depuis les derniers fichiers de shuffle encore disponibles. Les autres partitions ne sont pas recalculées. Pour une transformation *narrow*, une partition perdue ne dépend que d'une partition parente, donc le recalcul est peu coûteux. Pour un shuffle, la partition dépend de toutes les partitions parentes. Pour un lineage très long (algorithmes itératifs), on peut le couper avec `checkpoint()`, comme nous le ferons pour les composantes connexes en Partie 4.

## 6. Temps mesurés (comparaison en Partie 3)

| Mesure (API RDD) | Temps |
|---|---:|
| Pipeline complet : lecture MinIO → parsing JSON → dédoublonnage → filtre → CA par ville | 0,92 s |
| CA par ville sur `delivered` en cache | 0,38 s |
