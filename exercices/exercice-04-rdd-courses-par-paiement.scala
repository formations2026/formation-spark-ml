// ================================================================================================
//  EXERCICE 4 - Avec un RDD : les courses par paiement
//  Jour 1  ·  15 minutes  ·  niveau 3 sur 3  ·  RDD : textFile, map, reduceByKey, collect
// ================================================================================================
//  OBJECTIF : refaire à la main, ligne par ligne, ce que groupBy fait tout seul.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-04-rdd-courses-par-paiement.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Dans le fichier CSV, payment_type est la 10e colonne. On compte à partir de 0 : c'est donc l'indice 9.
//    - On fabrique des couples (mode de paiement, 1), puis on additionne les 1 de chaque mode.
//    - collect() ramène le résultat sur le poste : à réserver aux petits résultats.
//
//  RÉPONSE : exercices/corriges/exercice-04-rdd-courses-par-paiement.scala
// ================================================================================================

// ----- à compléter -----
// 1. Lire le fichier texte, et mettre de côté sa première ligne (les noms de colonnes)
val lignes = sc.textFile("data/trips.csv")
val entete = lignes.first()
// 2. Un couple (mode de paiement, 1) par course, puis la somme par mode
val parPaiement = (lignes.filter(_ != entete)
  .map(l => (l.split(",")(____), ____))
  .____(_ + _)
  .sortBy(-_._2))
// 3. Afficher
parPaiement.____().foreach(println)

// ----- ce que vous devez obtenir -----
//   (1,89995)
//   (2,26344)
//   (3,2411)
//   (4,1250)
