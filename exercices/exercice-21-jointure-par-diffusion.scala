// ================================================================================================
//  EXERCICE 21 - Jointure : diffuser la petite table
//  Jour 3  ·  12 minutes  ·  niveau 3 sur 3  ·  BroadcastHashJoin, SortMergeJoin, broadcast
// ================================================================================================
//  OBJECTIF : lire dans le plan d'exécution comment Spark joint les courses à la petite table des zones, puis l'en empêcher et le forcer.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-21-jointure-par-diffusion.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le plan d'exécution s'affiche avec explain().
//    - Le seuil de diffusion automatique : spark.sql.autoBroadcastJoinThreshold (-1 = jamais).
//    - Pour forcer la diffusion d'une table : broadcast(table).
//    - Pour revenir à la valeur par défaut d'un réglage : spark.conf.unset.
//
//  RÉPONSE : exercices/corriges/exercice-21-jointure-par-diffusion.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

// ----- à compléter -----
// 1. Par défaut : la petite table est envoyée à chaque executor (chercher BroadcastHashJoin)
trips.join(zones, trips("PULocationID") === zones("LocationID")).____()
// 2. Diffusion automatique interdite (chercher SortMergeJoin)
spark.conf.set("spark.sql.____", "-1")
trips.join(zones, trips("PULocationID") === zones("LocationID")).explain()
// 3. Diffusion forcée par le code, même avec le seuil à -1
trips.join(____(zones), trips("PULocationID") === zones("LocationID")).explain()
// 4. Remettre le réglage par défaut
spark.conf.____("spark.sql.autoBroadcastJoinThreshold")

// ----- ce que vous devez obtenir -----
//   1er plan : BroadcastHashJoin … BuildRight
//   2e plan (seuil à -1) : SortMergeJoin
//   3e plan (broadcast forcé) : BroadcastHashJoin
