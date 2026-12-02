// ================================================================================================
//  EXERCICE 36 (CORRIGÉ) - Mini : les réglages de l'AQE
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  spark.conf.get, AQE
// ================================================================================================
//  OBJECTIF : lire trois réglages de l'optimisation adaptative.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-36-mini-reglages-aqe.scala
// ================================================================================================

// 1. L'AQE est-elle active ?
spark.conf.get("spark.sql.adaptive.enabled")
// 2. Regroupe-t-elle les petites partitions après un shuffle ?
spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled")
// 3. Gère-t-elle les jointures déséquilibrées (une clé beaucoup plus fréquente) ?
spark.conf.get("spark.sql.adaptive.skewJoin.enabled")

// ----- ce que vous devez obtenir -----
//   spark.sql.adaptive.enabled : true
//   …coalescePartitions.enabled : true
//   …skewJoin.enabled : true

// ----- à comprendre -----
//   Les trois sont actifs par défaut : regrouper les petites partitions, découper celles qui sont trop grosses dans une jointure.
