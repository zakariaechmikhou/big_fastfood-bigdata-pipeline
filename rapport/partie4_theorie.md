# Partie 4 — Analyse de graphes avec GraphX et GraphFrames

## 1. Le graphe

Le graphe est construit à partir de la couche Silver (Partie 3), avec les commandes `DELIVERED` uniquement (15 354 commandes). C'est un graphe **biparti orienté** :
- **sommets** (`id`, `type`, `name`, `city`, `category`) : **6 938 clients** et **235 restaurants**, soit **7 173 sommets**. Les 235 restaurants comprennent les 200 du référentiel et les `R-9xx` absents du référentiel, gardés pour ne perdre aucune arête.
- **arêtes** (`src` = client, `dst` = restaurant, `nb_commandes`, `montant_total`) : une arête par couple client → restaurant, soit **13 047 arêtes**.

Les sommets et les arêtes sont **checkpointés** dans `s3a://lake/checkpoints/graphframes/` dès leur construction. Une première exécution a en effet saturé la mémoire du Driver (`OutOfMemoryError`) pendant `connectedComponents()`. À chaque itération, le plan logique contenait tout le lineage depuis Silver et grossissait sans arrêt. Le checkpoint coupe ce lineage : les algorithmes itératifs repartent d'un plan court.

## 2. Degrés

*inDegree* d'un restaurant = nombre de **clients distincts**. *outDegree* d'un client = nombre de **restaurants différents**.

| # | Restaurant | Ville | Catégorie | Clients distincts |
|---|---|---|---|---:|
| 1 | R-157 Brothers Burger - Belvédère | Casablanca | burger | 483 |
| 2 | R-188 Smash Big - Agdal | Rabat | burger | 279 |
| 3 | R-013 Rôtisserie Golden - Guéliz | Marrakech | poulet | 231 |
| 4 | R-147 Royal Tacos - Akkari | Rabat | tacos | 215 |
| 5 | R-153 Restaurant Chez Hamid - Maârif | Casablanca | marocain | 211 |
| 6 | R-012 Pizza Napoli - Bourgogne | Casablanca | pizza | 204 |
| 7 | R-098 Restaurant Tafilalet - Akkari | Rabat | marocain | 195 |
| 8 | R-158 Sicilia Pizza - Beni Makada | Tanger | pizza | 187 |
| 9 | R-062 Saigon Asian Food - Agdal | Rabat | asiatique | 175 |
| 10 | R-011 Restaurant Lmima - Aïn Sebaâ | Casablanca | marocain | 172 |

Côté clients, **C-03378** fréquente 13 restaurants différents (36 commandes, 6 134,50 MAD). Les suivants en fréquentent 9 ou 10.

## 3. PageRank (`resetProbability = 0,15`, `maxIter = 10`)

*(Insérer la capture du top 10 PageRank.)*

| # | Restaurant | PageRank | Clients | Livrées | Rang volume (P2) |
|---|---|---:|---:|---:|---:|
| 1 | R-157 Brothers Burger - Belvédère | 125,29 | 483 | 572 | 1 |
| 2 | R-188 Smash Big - Agdal | 72,60 | 279 | 357 | 2 |
| 3 | R-013 Rôtisserie Golden - Guéliz | 61,83 | 231 | 282 | 3 |
| 4 | R-153 Restaurant Chez Hamid - Maârif | 56,83 | 211 | 240 | 6 |
| 5 | R-147 Royal Tacos - Akkari | 54,28 | 215 | 245 | 4 |
| 6 | R-158 Sicilia Pizza - Beni Makada | 51,56 | 187 | 230 | 7 |
| 7 | R-012 Pizza Napoli - Bourgogne | 50,67 | 204 | 243 | 5 |
| 8 | R-098 Restaurant Tafilalet - Akkari | 48,06 | 195 | 222 | 8 |
| 9 | R-062 Saigon Asian Food - Agdal | 45,90 | 175 | 211 | 9 |
| 10 | R-011 Restaurant Lmima - Aïn Sebaâ | 44,18 | 172 | 205 | 10 |

**Comparaison avec le top 5 de la Partie 2.** Les trois premiers sont identiques (R-157, R-188, R-013). Ensuite, l'ordre change : R-153 passe de la 6ᵉ place en volume à la 4ᵉ en PageRank, et R-012 recule de la 5ᵉ à la 7ᵉ place.

Les deux mesures ne comptent pas la même chose :
- Le **top 5 de la Partie 2** compte des **commandes**. Un client qui commande 20 fois compte 20 fois.
- **PageRank** travaille sur un graphe **non pondéré**, avec une arête par couple. Un client fidèle ne compte qu'une fois, quel que soit son nombre de commandes. Chaque client distribue son score à parts égales entre les restaurants qu'il fréquente : un restaurant gagne donc plus à recevoir des clients **exclusifs** (petit outDegree) qu'à recevoir des clients qui se dispersent dans 10 restaurants.

R-153 a 211 clients pour 240 commandes. Ces clients sont plus exclusifs que ceux de R-012 (204 clients, 243 commandes), d'où son meilleur PageRank malgré un volume légèrement inférieur.

Le cas extrême est **R-031 (Royal Tacos - Guéliz)** : **22ᵉ** en volume (140 livraisons), alors que **104 de ces livraisons viennent de 5 clients seulement** (27, 25, 18, 17 et 17 commandes). Il n'a que 35 clients distincts et n'apparaît donc pas dans le haut du classement PageRank. Le volume brut peut être gonflé par quelques comptes très actifs, par exemple un comportement anormal à surveiller. PageRank mesure plutôt l'**audience réelle** d'un restaurant.

Le graphe étant biparti et orienté vers les restaurants, PageRank ne propage le score que sur un seul « saut ». Il reste donc très corrélé à l'inDegree, mais il le pondère par l'exclusivité des clients.

## 4. Composantes connexes

*(Insérer la capture du nombre de composantes.)*

`connectedComponents()`, qui ignore le sens des arêtes, a été lancé après `sc.setCheckpointDir("s3a://lake/checkpoints/graphframes/")`. Il trouve **12 composantes connexes**. **La plus grande compte 3 178 sommets** (3 082 clients et 96 restaurants), et correspond à **Casablanca**.

| Composante | Sommets | Clients | Restaurants | Ville |
|---|---:|---:|---:|---|
| 1 | 3 178 | 3 082 | 96 | Casablanca |
| 2 | 1 614 | 1 563 | 51 | Rabat |
| 3 | 1 315 | 1 270 | 45 | Marrakech |
| 4 | 1 049 | 1 014 | 35 | Tanger |
| 5 à 12 | 2 à 3 | 1 à 2 | 1 | — |

**Interprétation :**
- On obtient exactement **une grande composante par ville**. Un client ne commande que dans sa ville, donc aucune arête ne relie deux villes. À l'intérieur d'une ville, les clients partagent assez de restaurants pour que tout soit relié.
- Les **8 petites composantes** sont toutes des restaurants `R-9xx` absents du référentiel. Chacun a 1 ou 2 clients, et ces clients n'ont reçu aucune autre livraison sur la période : ils restent isolés. L'analyse de graphe confirme ainsi le problème de qualité de données repéré en Partie 3.

## 5. Recherche de motifs et recommandation

Le motif `(c)-[e1]->(r1); (c)-[e2]->(r2)` est filtré avec `r1.category = r2.category` et `r1.id < r2.id`. On garde ainsi deux restaurants différents de la même catégorie, et chaque paire n'est comptée qu'une fois. Résultat : **1 112 motifs pour 843 clients**. Les catégories où les clients « comparent » le plus sont marocain (267), pizza (233) et burger (196).

Exemples :

| Client | Catégorie | Restaurant 1 (commandes) | Restaurant 2 (commandes) |
|---|---|---|---|
| C-07379 | burger | R-026 Smash Bacon & Co (4) | R-188 Smash Big (6) |
| C-03378 | asiatique | R-062 Saigon Asian Food (6) | R-112 Noodles Dragon (2) |
| C-10626 | pizza | R-053 Pizza Al Forno (2) | R-063 Pizza Capri (6) |

**Recommandation simple (co-occurrence).** À partir des motifs, on compte pour chaque paire (r1, r2) de même catégorie le nombre de **clients communs**. Pour un client donné, on additionne ces scores sur les restaurants qu'il fréquente déjà, et on propose le meilleur restaurant **qu'il n'a jamais essayé**.

Exemple : **C-07379** (Rabat) commande en burger chez R-188, R-026 et R-032, et en tacos chez R-065 et R-169. On lui recommande d'abord **R-067 Smash Grill - Médina** (burger, score 25 : beaucoup de clients de ses trois restaurants burger y commandent aussi), puis **R-147 Royal Tacos - Akkari** (tacos, score 12).

## 6. `aggregateMessages`

Chaque arête envoie son `montant_total` vers sa destination (`sendToDst = AM.edge["montant_total"]`), et chaque restaurant additionne les messages reçus (`F.sum(AM.msg)`). Le top est R-157 avec 85 057 MAD, puis R-188 avec 55 491 MAD et R-062 avec 39 869 MAD. La **vérification** par `groupBy("dst").sum("montant_total")`, et directement sur les commandes Silver, donne **0 écart sur les 235 restaurants**, et un CA total identique de **2 290 108,00 MAD**. C'est aussi la somme des CA par ville des Parties 2 et 3.

On remarque que ce classement par CA diffère des deux autres. R-062 (asiatique) et R-109 (sushi) y montent, parce que leur panier moyen est élevé.

## 7. GraphX contre GraphFrames, et le modèle Pregel

| | GraphX | GraphFrames |
|---|---|---|
| Base | API **RDD** (Spark Core) | API **DataFrame** (Spark SQL) |
| Langage | **Scala/Java uniquement** | Scala, Java **et Python** |
| Modèle | `Graph[VD, ED]` : `VertexRDD[VD]` et `EdgeRDD[ED]`, types d'attributs fixés à la compilation | deux DataFrames `vertices` (colonne `id`) et `edges` (`src`, `dst`), attributs = colonnes quelconques |
| Requêtes | opérateurs de graphe (`mapVertices`, `subgraph`, `joinVertices`) et `Pregel` | **recherche de motifs** (`find`), filtres et jointures SQL sur les résultats |
| Optimisation | aucune optimisation de requête (lambdas opaques) | **Catalyst** et Tungsten (les motifs deviennent des jointures optimisées) |
| Algorithmes | PageRank, composantes connexes, triangles, plus courts chemins… | les mêmes (certains délèguent à GraphX en interne), plus BFS et motifs |

**Pourquoi GraphFrames en PySpark :** GraphX n'a **pas d'API Python**. Il repose sur des RDD typés `Graph[VD, ED]` et sur des fonctions Scala. GraphFrames s'appuie sur des DataFrames, qui existent en Python, et s'intègre directement à notre pipeline : la lecture Parquet depuis Silver, les jointures avec le référentiel et l'écriture des résultats se font avec la même API. Ses requêtes de motifs sont aussi beaucoup plus simples à écrire qu'avec GraphX.

**Le modèle Pregel** (« penser comme un sommet ») découpe un calcul de graphe en **super-étapes** synchronisées. À chaque super-étape :
1. chaque sommet **envoie des messages** le long de ses arêtes, à partir de son état et de celui de l'arête (*sendMsg*) ;
2. les messages destinés à un même sommet sont **combinés** par une fonction associative, par exemple une somme (*mergeMsg*) ;
3. chaque sommet **met à jour son état** avec le message reçu (*vprog*).

On répète jusqu'à convergence (plus aucun message) ou jusqu'à un nombre maximal d'itérations. `aggregateMessages` correspond à **une seule super-étape** : ici, envoi du montant vers le restaurant, puis somme. **PageRank** est une boucle Pregel. À chaque itération, chaque sommet envoie `rang / outDegree` à ses voisins, chaque sommet additionne ce qu'il reçoit, puis son nouveau rang vaut `0,15 + 0,85 × somme` (la probabilité de « téléportation » `resetProbability = 0,15` évite que le score reste bloqué). Nous faisons 10 itérations (`maxIter = 10`). Les **composantes connexes** suivent le même schéma : chaque sommet diffuse le plus petit identifiant qu'il connaît, jusqu'à ce que plus rien ne change. En Spark, chaque super-étape est une jointure suivie d'une agrégation (donc un shuffle), d'où l'importance des **checkpoints** pour éviter un lineage qui s'allonge à chaque itération.
