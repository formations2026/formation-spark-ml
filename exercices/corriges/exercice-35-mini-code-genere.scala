// ================================================================================================
//  EXERCICE 35 (CORRIGÉ) - Mini : le code que Spark génère (Tungsten)
//  Jour 3  ·  5 minutes  ·  niveau 2 sur 3  ·  Tungsten, whole-stage codegen, explain("codegen")
// ================================================================================================
//  OBJECTIF : voir combien de blocs de code Java Spark a générés pour une requête.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-35-mini-code-genere.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Couper l'AQE : son plan n'est définitif qu'après l'exécution, explain n'y verrait aucun bloc
spark.conf.set("spark.sql.adaptive.enabled", "false")
// 2. Le code Java généré pour un filtre suivi d'un regroupement (lire la première ligne)
trips.filter("trip_distance > 10").groupBy("PULocationID").count().explain("codegen")
// 3. Rétablir l'AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")

// ----- ce que vous devez obtenir -----
//   Found 2 WholeStageCodegen subtrees.
//   puis, pour chaque bloc, le code Java généré

// ----- à comprendre -----
//   Tungsten fusionne plusieurs opérations (lecture, filtre, regroupement) en une seule fonction Java : un bloc = une fonction.
//   Avec l'AQE active, ce plan n'est définitif qu'après l exécution : avant, explain("codegen") ne trouve aucun bloc.
//   Dans un plan ordinaire, les opérations fusionnées portent une étoile : *(1), *(2).
