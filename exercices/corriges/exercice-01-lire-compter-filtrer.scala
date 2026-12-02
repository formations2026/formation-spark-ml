// ================================================================================================
//  EXERCICE 1 (CORRIGÉ) - Lire, compter, filtrer
//  Jour 1  ·  8 minutes  ·  niveau 1 sur 3  ·  DataFrame : read, count, filter, orderBy
// ================================================================================================
//  OBJECTIF : trouver les trois courses les plus chères du fichier.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-01-lire-compter-filtrer.scala
// ================================================================================================

import org.apache.spark.sql.functions._

// 1. Lire le fichier des courses
val trips = spark.read.parquet("data/trips.parquet")
// 2. Combien de courses ?
trips.count()
// 3. Garder les courses de plus de 50 $, puis les compter
val cheres = trips.filter(col("total_amount") > 50)
cheres.count()
// 4. Les 3 plus chères : zone de départ, distance, montant
cheres.select("PULocationID", "trip_distance", "total_amount").orderBy(desc("total_amount")).show(3)

// ----- ce que vous devez obtenir -----
//   trips.count() : 120000
//   cheres.count() : 12355
//   les 3 plus chères : 230.38 $ (zone 238, 35.85 miles), puis 223.51 $ et 212.04 $

// ----- à comprendre -----
//   filter ne modifie pas trips : il renvoie un nouveau tableau, que l'on range dans cheres.
//   Environ une course sur dix dépasse 50 $ : 12 355 sur 120 000.
