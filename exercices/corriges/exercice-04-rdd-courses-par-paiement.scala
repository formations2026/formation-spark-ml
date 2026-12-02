// ================================================================================================
//  EXERCICE 4 (CORRIGÉ) - Avec un RDD : les courses par paiement
//  Jour 1  ·  15 minutes  ·  niveau 3 sur 3  ·  RDD : textFile, map, reduceByKey, collect
// ================================================================================================
//  OBJECTIF : refaire à la main, ligne par ligne, ce que groupBy fait tout seul.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-04-rdd-courses-par-paiement.scala
// ================================================================================================

// 1. Lire le fichier texte, et mettre de côté sa première ligne (les noms de colonnes)
val lignes = sc.textFile("data/trips.csv")
val entete = lignes.first()
// 2. Un couple (mode de paiement, 1) par course, puis la somme par mode
val parPaiement = (lignes.filter(_ != entete)
  .map(l => (l.split(",")(9), 1))
  .reduceByKey(_ + _)
  .sortBy(-_._2))
// 3. Afficher
parPaiement.collect().foreach(println)

// ----- ce que vous devez obtenir -----
//   (1,89995)
//   (2,26344)
//   (3,2411)
//   (4,1250)

// ----- à comprendre -----
//   Dans ce jeu de données, 1 = carte et 2 = espèces : trois courses sur quatre sont payées par carte.
//   reduceByKey(_ + _) additionne les 1 de chaque clé. C'est exactement ce que fait groupBy("payment_type").count().
