// ================================================================================================
//  EXERCICE 20 (CORRIGÉ) - L'AQE regroupe les petites partitions
//  Jour 3  ·  10 minutes  ·  niveau 2 sur 3  ·  spark.sql.shuffle.partitions, AQE, getNumPartitions
// ================================================================================================
//  OBJECTIF : compter les partitions produites par un groupBy, avec l'optimisation adaptative (AQE) coupée puis active.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-20-aqe-regroupe-les-partitions.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Le nombre de partitions après un regroupement : 200, la valeur par défaut
spark.conf.set("spark.sql.shuffle.partitions", "200")
// 2. AQE coupée : combien de partitions après le groupBy ?
spark.conf.set("spark.sql.adaptive.enabled", "false")
trips.groupBy("PULocationID").count().rdd.getNumPartitions
// 3. AQE active : Spark regroupe les petites partitions après le shuffle
spark.conf.set("spark.sql.adaptive.enabled", "true")
trips.groupBy("PULocationID").count().rdd.getNumPartitions

// ----- ce que vous devez obtenir -----
//   spark.sql.shuffle.partitions : 200
//   AQE coupée : 200 partitions
//   AQE active : 1 partition

// ----- à comprendre -----
//   Sans AQE, un groupBy produit toujours 200 partitions, même pour 263 lignes de résultat : 200 petites tâches.
//   Avec l'AQE, Spark mesure la taille réelle après le shuffle et regroupe : une seule partition suffit ici.
//   Le réglage 200 vaut pour de gros volumes ; l'AQE l'ajuste toute seule aux données réelles.
