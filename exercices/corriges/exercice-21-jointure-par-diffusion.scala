// ================================================================================================
//  EXERCICE 21 (CORRIGÉ) - Jointure : diffuser la petite table
//  Jour 3  ·  12 minutes  ·  niveau 3 sur 3  ·  BroadcastHashJoin, SortMergeJoin, broadcast
// ================================================================================================
//  OBJECTIF : lire dans le plan d'exécution comment Spark joint les courses à la petite table des zones, puis l'en empêcher et le forcer.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-21-jointure-par-diffusion.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

// 1. Par défaut : la petite table est envoyée à chaque executor (chercher BroadcastHashJoin)
trips.join(zones, trips("PULocationID") === zones("LocationID")).explain()
// 2. Diffusion automatique interdite (chercher SortMergeJoin)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
trips.join(zones, trips("PULocationID") === zones("LocationID")).explain()
// 3. Diffusion forcée par le code, même avec le seuil à -1
trips.join(broadcast(zones), trips("PULocationID") === zones("LocationID")).explain()
// 4. Remettre le réglage par défaut
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

// ----- ce que vous devez obtenir -----
//   1er plan : BroadcastHashJoin … BuildRight
//   2e plan (seuil à -1) : SortMergeJoin
//   3e plan (broadcast forcé) : BroadcastHashJoin

// ----- à comprendre -----
//   BroadcastHashJoin : la petite table (265 zones) est copiée sur chaque executor ; les courses ne bougent pas.
//   SortMergeJoin : les deux côtés sont triés et redistribués (shuffle) : bien plus coûteux sur de gros volumes.
//   broadcast(table) force la diffusion. À réserver aux tables qui tiennent en mémoire.
