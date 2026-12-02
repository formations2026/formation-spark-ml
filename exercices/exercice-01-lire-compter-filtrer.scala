// ================================================================================================
//  EXERCICE 1 - Lire, compter, filtrer
//  Jour 1  ·  8 minutes  ·  niveau 1 sur 3  ·  DataFrame : read, count, filter, orderBy
// ================================================================================================
//  OBJECTIF : trouver les trois courses les plus chères du fichier.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (5 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-01-lire-compter-filtrer.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le fichier est au format Parquet : la méthode de lecture porte ce nom.
//    - Le montant payé est dans la colonne total_amount.
//    - Pour trier du plus grand au plus petit : desc.
//
//  RÉPONSE : exercices/corriges/exercice-01-lire-compter-filtrer.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._

// ----- à compléter -----
// 1. Lire le fichier des courses
val trips = spark.read.____("data/trips.parquet")
// 2. Combien de courses ?
trips.____()
// 3. Garder les courses de plus de 50 $, puis les compter
val cheres = trips.____(col("____") > 50)
cheres.count()
// 4. Les 3 plus chères : zone de départ, distance, montant
cheres.select("PULocationID", "trip_distance", "total_amount").orderBy(____("total_amount")).show(3)

// ----- ce que vous devez obtenir -----
//   trips.count() : 120000
//   cheres.count() : 12355
//   les 3 plus chères : 230.38 $ (zone 238, 35.85 miles), puis 223.51 $ et 212.04 $
