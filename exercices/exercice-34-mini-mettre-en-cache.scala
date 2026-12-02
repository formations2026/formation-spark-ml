// ================================================================================================
//  EXERCICE 34 - Mini : garder un résultat en mémoire
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  cache, storageLevel
// ================================================================================================
//  OBJECTIF : mettre un DataFrame en cache et vérifier où Spark le garde.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-34-mini-mettre-en-cache.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Garder en mémoire pour les calculs suivants : cache().
//    - Où et comment il est gardé : storageLevel.
//
//  RÉPONSE : exercices/corriges/exercice-34-mini-mettre-en-cache.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Les courses de plus de 10 miles, gardées en mémoire
val longues = trips.filter("trip_distance > 10").____()
// 2. Le premier count remplit le cache ; le second le relit
longues.count()
longues.count()
// 3. Où est-il gardé ?
longues.____

// ----- ce que vous devez obtenir -----
//   premier count : 8871
//   second count : 8871 (relu depuis le cache)
//   StorageLevel(disk, memory, deserialized, 1 replicas)
