// ================================================================================================
//  EXERCICE 19 (CORRIGÉ) - Un Dataset typé : des objets Scala
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  case class, as[T], filter et map typés
// ================================================================================================
//  OBJECTIF : transformer le DataFrame en Dataset de courses, puis calculer le prix au mile avec du Scala ordinaire.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-19-dataset-type.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Une classe qui décrit une course : trois champs, avec leur type
case class Course(PULocationID: Int, trip_distance: Double, total_amount: Double)
// 2. Le DataFrame devient un Dataset de Course
val ds = trips.select("PULocationID", "trip_distance", "total_amount").as[Course]
// 3. Filtrer et transformer en Scala : c.total_amount est un vrai Double, vérifié à la compilation
val prixMile = ds.filter(c => c.trip_distance > 1).map(c => c.total_amount / c.trip_distance)
prixMile.describe().show()

// ----- ce que vous devez obtenir -----
//   count  | 97769
//   mean   | 9.589740987083315
//   stddev | 2.888407139163631
//   min    | 2.309824453341546
//   max    | 86.0091743119266

// ----- à comprendre -----
//   Le prix moyen est d'environ 9,59 $ par mile, pour les 97 769 courses de plus d'un mile.
//   Avec un Dataset, une faute de frappe (c.total_amout) est signalée à la compilation, pas au moment du calcul.
//   La colonne du résultat s'appelle value : c'est le nom donné à un Dataset de Double.
