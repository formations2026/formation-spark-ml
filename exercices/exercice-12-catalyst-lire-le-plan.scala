// ================================================================================================
//  EXERCICE 12 - Lire le plan d'exécution : Parquet contre CSV
//  Jour 3  ·  10 minutes  ·  niveau 2 sur 3  ·  explain, Catalyst, AQE
// ================================================================================================
//  OBJECTIF : afficher le plan de la même requête sur du Parquet puis sur du CSV, et repérer ce qui change.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (3 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-12-catalyst-lire-le-plan.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le plan détaillé s'obtient avec explain("formatted").
//    - Un réglage de Spark se lit avec spark.conf.get.
//    - Pour lire un CSV avec les bons types sans les deviner, on lui donne le schema du Parquet.
//
//  RÉPONSE : exercices/corriges/exercice-12-catalyst-lire-le-plan.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. La requête : montant moyen par zone, pour les courses de plus de 10 miles
val req = trips.filter("trip_distance > 10").groupBy("PULocationID").agg(avg("total_amount"))
// 2. Son plan détaillé (source Parquet)
req.____("formatted")
// 3. L'optimisation adaptative (AQE) est-elle active ?
spark.conf.____("spark.sql.adaptive.enabled")
// 4. La même requête sur le fichier CSV
val csv = spark.read.option("header", "true").____(trips.schema).csv("data/trips.csv")
csv.filter("trip_distance > 10").groupBy("PULocationID").agg(avg("total_amount")).explain("formatted")

// ----- ce que vous devez obtenir -----
//   plan Parquet : Scan parquet … Batched: true
//   PushedFilters: [IsNotNull(trip_distance), GreaterThan(trip_distance,10.0)]
//   ReadSchema : 3 colonnes (trip_distance, PULocationID, total_amount)
//   spark.sql.adaptive.enabled : true
//   plan CSV : Scan csv … Batched: false, mêmes PushedFilters, même ReadSchema
