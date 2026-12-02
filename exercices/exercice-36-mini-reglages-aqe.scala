// ================================================================================================
//  EXERCICE 36 - Mini : les réglages de l'AQE
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  spark.conf.get, AQE
// ================================================================================================
//  OBJECTIF : lire trois réglages de l'optimisation adaptative.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-36-mini-reglages-aqe.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Lire un réglage : spark.conf.get.
//    - Les réglages de l'AQE commencent par spark.sql.adaptive.
//
//  RÉPONSE : exercices/corriges/exercice-36-mini-reglages-aqe.scala
// ================================================================================================

// ----- à compléter -----
// 1. L'AQE est-elle active ?
spark.conf.____("spark.sql.adaptive.enabled")
// 2. Regroupe-t-elle les petites partitions après un shuffle ?
spark.conf.get("spark.sql.____.coalescePartitions.enabled")
// 3. Gère-t-elle les jointures déséquilibrées (une clé beaucoup plus fréquente) ?
spark.conf.get("spark.sql.adaptive.skewJoin.enabled")

// ----- ce que vous devez obtenir -----
//   spark.sql.adaptive.enabled : true
//   …coalescePartitions.enabled : true
//   …skewJoin.enabled : true
