// ================================================================================================
//  EXERCICE 2 - Le top 5 des zones de départ, avec leur nom
//  Jour 1  ·  12 minutes  ·  niveau 2 sur 3  ·  groupBy, join, orderBy
// ================================================================================================
//  OBJECTIF : afficher les 5 zones d'où partent le plus de courses, avec leur nom et leur arrondissement.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-02-top5-zones-avec-noms.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Pour compter par zone, on regroupe d'abord : groupBy.
//    - Dans le fichier des zones, le numéro de zone s'appelle LocationID.
//    - show(5, false) : 5 lignes, sans couper les noms longs.
//
//  RÉPONSE : exercices/corriges/exercice-02-top5-zones-avec-noms.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

// ----- à compléter -----
val top = (trips.____("PULocationID").count()
  .join(zones, col("PULocationID") === zones("____"))
  .orderBy(____("count"))
  .select("Zone", "Borough", "count"))
top.show(____, false)

// ----- ce que vous devez obtenir -----
//   Midtown Center | Manhattan | 3509
//   Upper East Side South | Manhattan | 3277
//   JFK Airport | Queens | 3071
//   Upper East Side North | Manhattan | 2950
//   Midtown East | Manhattan | 2790
