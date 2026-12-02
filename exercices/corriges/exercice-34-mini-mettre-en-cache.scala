// ================================================================================================
//  EXERCICE 34 (CORRIGÉ) - Mini : garder un résultat en mémoire
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  cache, storageLevel
// ================================================================================================
//  OBJECTIF : mettre un DataFrame en cache et vérifier où Spark le garde.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-34-mini-mettre-en-cache.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Les courses de plus de 10 miles, gardées en mémoire
val longues = trips.filter("trip_distance > 10").cache()
// 2. Le premier count remplit le cache ; le second le relit
longues.count()
longues.count()
// 3. Où est-il gardé ?
longues.storageLevel

// ----- ce que vous devez obtenir -----
//   premier count : 8871
//   second count : 8871 (relu depuis le cache)
//   StorageLevel(disk, memory, deserialized, 1 replicas)

// ----- à comprendre -----
//   cache() est paresseux : c'est le premier count qui remplit le cache.
//   Mémoire d'abord, disque si la mémoire manque : c'est le niveau par défaut d'un DataFrame.
//   La Spark UI, onglet Storage, montre le DataFrame en cache et sa taille.
