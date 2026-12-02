// ================================================================================================
//  EXERCICE 19 - Un Dataset typé : des objets Scala
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  case class, as[T], filter et map typés
// ================================================================================================
//  OBJECTIF : transformer le DataFrame en Dataset de courses, puis calculer le prix au mile avec du Scala ordinaire.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-19-dataset-type.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Une classe de données Scala se déclare avec case class.
//    - Un DataFrame devient un Dataset typé avec as[Course].
//    - Pour transformer chaque élément : map.
//    - Un résumé statistique (moyenne, minimum, maximum) : describe().
//
//  RÉPONSE : exercices/corriges/exercice-19-dataset-type.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Une classe qui décrit une course : trois champs, avec leur type
____ Course(PULocationID: Int, trip_distance: Double, total_amount: Double)
// 2. Le DataFrame devient un Dataset de Course
val ds = trips.select("PULocationID", "trip_distance", "total_amount").____[Course]
// 3. Filtrer et transformer en Scala : c.total_amount est un vrai Double, vérifié à la compilation
val prixMile = ds.filter(c => c.trip_distance > 1).____(c => c.total_amount / c.trip_distance)
prixMile.____().show()

// ----- ce que vous devez obtenir -----
//   count  | 97769
//   mean   | 9.589740987083315
//   stddev | 2.888407139163631
//   min    | 2.309824453341546
//   max    | 86.0091743119266
