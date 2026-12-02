// ================================================================================================
//  EXERCICE 12 (CORRIGÉ) - Lire le plan d'exécution : Parquet contre CSV
//  Jour 3  ·  10 minutes  ·  niveau 2 sur 3  ·  explain, Catalyst, AQE
// ================================================================================================
//  OBJECTIF : afficher le plan de la même requête sur du Parquet puis sur du CSV, et repérer ce qui change.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-12-catalyst-lire-le-plan.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. La requête : montant moyen par zone, pour les courses de plus de 10 miles
val req = trips.filter("trip_distance > 10").groupBy("PULocationID").agg(avg("total_amount"))
// 2. Son plan détaillé (source Parquet)
req.explain("formatted")
// 3. L'optimisation adaptative (AQE) est-elle active ?
spark.conf.get("spark.sql.adaptive.enabled")
// 4. La même requête sur le fichier CSV
val csv = spark.read.option("header", "true").schema(trips.schema).csv("data/trips.csv")
csv.filter("trip_distance > 10").groupBy("PULocationID").agg(avg("total_amount")).explain("formatted")

// ----- ce que vous devez obtenir -----
//   plan Parquet : Scan parquet … Batched: true
//   PushedFilters: [IsNotNull(trip_distance), GreaterThan(trip_distance,10.0)]
//   ReadSchema : 3 colonnes (trip_distance, PULocationID, total_amount)
//   spark.sql.adaptive.enabled : true
//   plan CSV : Scan csv … Batched: false, mêmes PushedFilters, même ReadSchema

// ----- à comprendre -----
//   Dans les deux cas, Catalyst pousse le filtre vers la lecture et ne garde que 3 colonnes sur 19.
//   La différence est physique : Parquet se lit par paquets de valeurs (Batched: true), le CSV ligne par ligne.
//   AdaptiveSparkPlan, tout en haut du plan, signale que l'AQE pourra ajuster le plan pendant l'exécution.
