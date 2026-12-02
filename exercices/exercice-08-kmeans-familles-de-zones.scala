// ================================================================================================
//  EXERCICE 8 - Regrouper les zones en familles
//  Jour 2  ·  15 minutes  ·  niveau 3 sur 3  ·  agg, StandardScaler, KMeans
// ================================================================================================
//  OBJECTIF : décrire chaque zone de départ par trois chiffres, puis laisser K-means former 3 familles de zones.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-08-kmeans-familles-de-zones.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Plusieurs calculs par groupe à la fois : agg.
//    - Avant K-means, on met les variables à la même échelle : StandardScaler.
//    - Le nombre de groupes se règle avec setK.
//    - K-means range le numéro du groupe dans la colonne prediction.
//
//  RÉPONSE : exercices/corriges/exercice-08-kmeans-familles-de-zones.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{VectorAssembler, StandardScaler}
import org.apache.spark.ml.clustering.KMeans
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Une ligne par zone : nombre de courses, montant moyen, distance moyenne
val parZone = (trips.groupBy("PULocationID")
  .____(count("*").as("courses"), avg("total_amount").as("montant"),
       avg("trip_distance").as("distance")))
// 2. Le pipeline : rassembler, mettre à l'échelle, regrouper en 3 familles
val pipeK = new Pipeline().setStages(Array(
  new VectorAssembler().setInputCols(Array("courses", "montant", "distance")).setOutputCol("brut"),
  new ____().setInputCol("brut").setOutputCol("features").setWithMean(true).setWithStd(true),
  new KMeans().____(3).setSeed(1)))
val groupes = pipeK.fit(parZone).transform(parZone)
// 3. Décrire chaque famille
(groupes.groupBy("____")
  .agg(count("*").as("zones"), round(avg("courses")).as("courses"),
       round(avg("montant"), 1).as("montant"), round(avg("distance"), 1).as("distance"))
  .orderBy("prediction").show())

// ----- ce que vous devez obtenir -----
//   famille 0 : 218 zones | 158 courses en moyenne | 22.3 $ | 2.8 miles
//   famille 1 :   2 zones | 2651 courses | 85.9 $ | 14.0 miles
//   famille 2 :  43 zones | 1866 courses | 25.3 $ | 2.8 miles
