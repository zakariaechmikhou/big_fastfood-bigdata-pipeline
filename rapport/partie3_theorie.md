# Partie 3 — Spark SQL et DataFrames

## 1. Lecture avec schéma explicite

Les deux sources sont lues avec un `StructType` : `orders_history.jsonl` sur 10 colonnes, avec `amount_mad` en `double`, `items_count` en `int` et `event_time` en `timestamp`, et `restaurants.json` sur 6 colonnes. Sans schéma, Spark lit d'abord tout le fichier pour en **deviner** les types. Le fichier est alors lu deux fois, et les types déduits peuvent être faux ou instables (`event_time` resterait une chaîne de caractères, par exemple). Le schéma explicite permet une seule lecture et des types garantis. Il permet aussi à Catalyst de ne lire que les colonnes utiles (`ReadSchema` dans le plan physique).

Après `dropDuplicates(["order_id", "status"])`, il reste 48 962 événements, dont 15 354 livrés. Ce sont les mêmes chiffres qu'en Partie 2.

## 2. Résultats

**CA par ville** : l'API DataFrame (`groupBy().agg()`) et le SQL (`createOrReplaceTempView` + `spark.sql`) donnent **exactement** les mêmes résultats que la Partie 2 : Casablanca 1 001 411,50 MAD, Rabat 542 624,00, Marrakech 407 148,00, Tanger 338 924,50. Les deux API passent par le même optimiseur Catalyst et produisent le même plan physique.

**Jointure avec le référentiel restaurants.** Nous faisons une jointure **gauche** (`left`). En effet, **41 commandes livrées (6 424,50 MAD)** concernent des restaurants absents du référentiel (`R-901` à `R-999`). Une jointure interne les aurait retirées du CA sans le signaler. Elles sont classées dans la catégorie « (inconnu) ».

CA (MAD) par catégorie et par ville :

| Catégorie | Casablanca | Rabat | Marrakech | Tanger | Total |
|---|---:|---:|---:|---:|---:|
| pizza | 155 626,0 | 92 360,5 | 65 033,0 | 96 840,5 | 409 860,0 |
| burger | 185 784,0 | 110 855,5 | 36 253,5 | 26 004,0 | 358 897,0 |
| marocain | 189 139,5 | 82 707,0 | 46 838,5 | 28 555,0 | 347 240,0 |
| sushi | 141 643,0 | 33 138,5 | 54 375,0 | 38 645,0 | 267 801,5 |
| tacos | 88 036,5 | 62 760,5 | 54 288,0 | 37 392,5 | 242 477,5 |
| poulet | 62 879,5 | 34 062,5 | 66 386,5 | 48 772,0 | 212 100,5 |
| asiatique | 58 141,5 | 65 229,0 | 20 879,0 | 16 852,0 | 161 101,5 |
| healthy | 40 303,5 | 30 482,5 | 28 899,0 | 27 182,5 | 126 867,5 |
| sandwich | 51 147,0 | 24 581,0 | 23 378,5 | 7 452,0 | 106 558,5 |
| patisserie | 26 560,0 | 4 454,0 | 9 366,0 | 10 399,5 | 50 779,5 |
| (inconnu) | 2 151,0 | 1 993,0 | 1 451,0 | 829,5 | 6 424,5 |

## 3. UDF `distance_band` contre `when/otherwise`

Les deux versions donnent un résultat identique (0 ligne différente) : 12 498 trajets courts, 30 735 moyens et 5 729 longs. Sur le même calcul, l'**UDF Python prend 0,454 s** contre **0,123 s pour `when/otherwise`**, soit **3,7 fois plus vite**.

Pourquoi la version native est plus performante :
- **L'UDF est une boîte noire pour Catalyst.** Il ne peut ni l'optimiser, ni la simplifier, ni pousser un filtre à travers elle.
- **Elle oblige à sortir de la JVM.** Dans le plan physique, l'UDF apparaît comme un opérateur `BatchEvalPython`. Les lignes sont converties du format binaire Tungsten vers des objets, sérialisées (pickle), envoyées à un processus Python sur chaque executor, évaluées ligne par ligne, puis renvoyées et désérialisées.
- **`when/otherwise` devient une expression `CASE WHEN`.** Catalyst la connaît, et Tungsten la compile en bytecode Java dans le *whole-stage code generation* (préfixe `*(n)` dans le plan). Elle s'exécute directement sur les données binaires, sans aucune copie.

## 4. Écriture en Parquet dans la couche Silver

La table Silver contient les événements dédoublonnés de tous les statuts, enrichis avec le nom et la catégorie du restaurant, la `distance_band` et une colonne `event_date`. Elle est écrite dans `s3a://lake/silver/orders_history/` avec `partitionBy("city")`, ce qui crée 4 dossiers : `city=Casablanca`, `city=Marrakech`, `city=Rabat` et `city=Tanger`. Au total, 48 962 lignes ont été écrites puis relues. Un filtre `city = 'Rabat'` ne lit plus que le dossier correspondant (*partition pruning*, visible dans `PartitionFilters`). Le format Parquet est colonnaire et compressé, et il garde le schéma : la Partie 4 le relit sans reparser de JSON.

## 5. `explain(True)` sur la jointure

*(Insérer la capture de la sortie de `explain(True)` ; texte complet dans `notebooks/explain_jointure_partie3.txt`.)*

Requête : lecture → `dropDuplicates` → `filter(DELIVERED)` → jointure gauche avec les restaurants → CA par ville et par catégorie.

- **Plan logique (*Parsed* puis *Analyzed*)** : c'est la traduction directe du code. Le `Filter (status = DELIVERED)` est placé **au-dessus** du `Deduplicate`, et toutes les colonnes sont conservées (`Project` sur 12 colonnes). Le plan *Analyzed* résout les noms de colonnes et les types grâce au catalogue (`city: string, ca_mad: double`…).
- **Plan optimisé par Catalyst (*Optimized*)**, où l'on voit les règles d'optimisation appliquées :
  - *Predicate pushdown* : le filtre est descendu **sous le dédoublonnage**, juste au-dessus de la lecture. C'est possible parce que `status` fait partie de la clé de dédoublonnage. On dédoublonne donc environ 15 000 lignes au lieu de 50 000.
  - Ajout automatique de `isnotnull(status)` et `isnotnull(restaurant_id)`.
  - *Column pruning* : on ne garde que `order_id, restaurant_id, city, status, amount_mad` côté commandes et `restaurant_id, category` côté restaurants.
  - Le `Deduplicate` est réécrit en `Aggregate(first(...))`.
- **Plan physique** : le filtre arrive jusqu'à la source (`FileScan json … PushedFilters: [IsNotNull(status), EqualTo(status,DELIVERED)]`, et `ReadSchema` limité à 5 colonnes). La stratégie de jointure choisie est un **`BroadcastHashJoin … LeftOuter, BuildRight`**. Le référentiel des restaurants (200 lignes, quelques Ko) est bien en dessous de `spark.sql.autoBroadcastJoinThreshold` (10 Mo). Il est donc envoyé une seule fois à chaque executor (`BroadcastExchange`) sous forme de table de hachage, et le côté commandes n'est pas redistribué.
- **Contre-exemple** : avec `autoBroadcastJoinThreshold = -1`, Catalyst choisit un **`SortMergeJoin`**. Il faut alors un `Exchange hashpartitioning(restaurant_id)` et un `Sort` **des deux côtés** : deux shuffles et deux tris supplémentaires. Ici 0,431 s contre 0,399 s, un écart faible parce que les données sont petites. L'écart grandit avec le volume.

## 6. RDD, DataFrame et Dataset

Mêmes données et même traitement (lecture depuis MinIO → parsing → dédoublonnage → filtre → CA par ville), meilleur temps sur 5 exécutions :

| API | Temps | Facteur |
|---|---:|---:|
| RDD (Partie 2) | 0,700 s | 1 |
| DataFrame | 0,278 s | ×2,5 |
| SQL | 0,213 s | ×3,3 |

| | RDD | DataFrame | Dataset |
|---|---|---|---|
| Typage | Objets quelconques (ici des `dict` Python), sans schéma | Schéma connu (colonnes typées), vérifié à l'**exécution** | Objets typés (classes Scala/Java), vérifiés à la **compilation** |
| Optimisation | Aucune : Spark exécute les lambdas dans l'ordre écrit | **Catalyst** (pushdown, pruning, choix de la jointure) et **Tungsten** (format binaire hors tas, génération de code) | Catalyst et Tungsten, avec des encodeurs typés |
| Exécution en PySpark | Chaque ligne passe par un processus Python (sérialisation pickle aller-retour) | Tout reste dans la JVM : Python ne fait que décrire le plan | **N'existe pas en Python** (langage non typé statiquement) : seulement en Scala et Java |
| Usage | Contrôle fin, données non structurées | Données structurées, cas général | Scala/Java avec sûreté de type |

Notre mesure confirme cette différence. En RDD, chacun des 50 000 événements est parsé par `json.loads` en Python, puis sérialisé et désérialisé entre la JVM et Python à chaque stage. Le dédoublonnage porte sur les 50 000 lignes complètes. En DataFrame, la lecture JSON se fait dans la JVM avec le schéma, le filtre est appliqué dès la lecture et seules 5 colonnes sont conservées. Les agrégations utilisent du code compilé sur des données binaires. Le **SQL** est équivalent au DataFrame (même Catalyst, même plan) ; la petite différence vient de la façon dont nous avons écrit le dédoublonnage (`DISTINCT` sur 4 colonnes). Le **Dataset** apporterait en plus la vérification des types à la compilation, mais il n'est pas disponible en PySpark. Pour nous, le DataFrame est donc l'API structurée de référence.
