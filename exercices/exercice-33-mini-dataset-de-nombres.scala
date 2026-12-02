// ================================================================================================
//  EXERCICE 33 - Mini : un Dataset à partir d'une liste
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  toDS, map, Encoder
// ================================================================================================
//  OBJECTIF : transformer une liste Scala en Dataset distribué, puis doubler chaque nombre.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-33-mini-dataset-de-nombres.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Une liste Scala devient un Dataset avec toDS().
//    - Transformer chaque élément : map.
//
//  RÉPONSE : exercices/corriges/exercice-33-mini-dataset-de-nombres.scala
// ================================================================================================

// ----- à compléter -----
// 1. Une liste Scala devient un Dataset distribué (Spark choisit l'Encoder des entiers)
val nombres = Seq(3, 1, 4, 1, 5, 9).____()
// 2. Doubler chaque nombre, puis rapatrier le résultat
nombres.____(n => n * 2).collect()

// ----- ce que vous devez obtenir -----
//   Array(6, 2, 8, 2, 10, 18)
