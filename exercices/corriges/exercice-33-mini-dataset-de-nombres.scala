// ================================================================================================
//  EXERCICE 33 (CORRIGÉ) - Mini : un Dataset à partir d'une liste
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  toDS, map, Encoder
// ================================================================================================
//  OBJECTIF : transformer une liste Scala en Dataset distribué, puis doubler chaque nombre.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-33-mini-dataset-de-nombres.scala
// ================================================================================================

// 1. Une liste Scala devient un Dataset distribué (Spark choisit l'Encoder des entiers)
val nombres = Seq(3, 1, 4, 1, 5, 9).toDS()
// 2. Doubler chaque nombre, puis rapatrier le résultat
nombres.map(n => n * 2).collect()

// ----- ce que vous devez obtenir -----
//   Array(6, 2, 8, 2, 10, 18)

// ----- à comprendre -----
//   toDS crée un Dataset[Int] : Spark choisit tout seul l'Encoder qui range les entiers en mémoire.
//   collect() rapatrie le résultat sur le driver : à réserver aux petits résultats.
