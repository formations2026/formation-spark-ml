// ================================================================================================
//  EXERCICE 20 - L'AQE regroupe les petites partitions
//  Jour 3  ·  10 minutes  ·  niveau 2 sur 3  ·  spark.sql.shuffle.partitions, AQE, getNumPartitions
// ================================================================================================
//  OBJECTIF : compter les partitions produites par un groupBy, avec l'optimisation adaptative (AQE) coupée puis active.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-20-aqe-regroupe-les-partitions.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Un réglage se change avec spark.conf.set.
//    - Le réglage du nombre de partitions après un regroupement : spark.sql.shuffle.partitions.
//    - Le nombre de partitions d'un résultat : rdd.getNumPartitions.
//    - Pour réactiver un réglage booléen : "true".
//
//  RÉPONSE : exercices/corriges/exercice-20-aqe-regroupe-les-partitions.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Le nombre de partitions après un regroupement : 200, la valeur par défaut
spark.conf.set("spark.sql.shuffle.____", "200")
// 2. AQE coupée : combien de partitions après le groupBy ?
spark.conf.____("spark.sql.adaptive.enabled", "false")
trips.groupBy("PULocationID").count().rdd.____
// 3. AQE active : Spark regroupe les petites partitions après le shuffle
spark.conf.set("spark.sql.adaptive.enabled", "____")
trips.groupBy("PULocationID").count().rdd.getNumPartitions

// ----- ce que vous devez obtenir -----
//   spark.sql.shuffle.partitions : 200
//   AQE coupée : 200 partitions
//   AQE active : 1 partition
