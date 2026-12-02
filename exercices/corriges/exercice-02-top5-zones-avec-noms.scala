// ================================================================================================
//  EXERCICE 2 (CORRIGÉ) - Le top 5 des zones de départ, avec leur nom
//  Jour 1  ·  12 minutes  ·  niveau 2 sur 3  ·  groupBy, join, orderBy
// ================================================================================================
//  OBJECTIF : afficher les 5 zones d'où partent le plus de courses, avec leur nom et leur arrondissement.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-02-top5-zones-avec-noms.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

val top = (trips.groupBy("PULocationID").count()
  .join(zones, col("PULocationID") === zones("LocationID"))
  .orderBy(desc("count"))
  .select("Zone", "Borough", "count"))
top.show(5, false)

// ----- ce que vous devez obtenir -----
//   Midtown Center | Manhattan | 3509
//   Upper East Side South | Manhattan | 3277
//   JFK Airport | Queens | 3071
//   Upper East Side North | Manhattan | 2950
//   Midtown East | Manhattan | 2790

// ----- à comprendre -----
//   groupBy(...).count() crée une colonne qui s'appelle count : c'est elle que l'on trie.
//   La jointure rapproche deux colonnes de noms différents : PULocationID côté courses, LocationID côté zones.
