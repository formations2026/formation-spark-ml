// ================================================================================================
//  EXERCICE 7 - Un arbre trop profond apprend par cœur
//  Jour 2  ·  15 minutes  ·  niveau 3 sur 3  ·  DecisionTreeClassifier, exactitude, sur-apprentissage
// ================================================================================================
//  OBJECTIF : voir le sur-apprentissage de ses propres yeux, en comparant la part de bonnes réponses sur le train et sur le test pour 5 profondeurs d'arbre.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (5 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-07-arbre-trop-profond.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le pourboire est dans la colonne tip_amount.
//    - La part de bonnes réponses s'appelle accuracy (exactitude).
//    - La profondeur d'un arbre se règle avec setMaxDepth.
//    - On apprend sur trainC ; la seconde note se calcule sur testC.
//
//  RÉPONSE : exercices/corriges/exercice-07-arbre-trop-profond.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Paiements par carte ; label = 1 si pourboire, 0 sinon
val dfc = (trips.filter("trip_distance > 0 AND payment_type = 1")
  .withColumn("heure", hour(col("tpep_pickup_datetime")))
  .withColumn("label", (col("____") > 0).cast("double")))
val Array(trainC, testC) = dfc.randomSplit(Array(0.8, 0.2), seed = 7)
val assC = (new VectorAssembler()
  .setInputCols(Array("trip_distance", "heure", "passenger_count", "PULocationID"))
  .setOutputCol("features"))
val exa = new MulticlassClassificationEvaluator().setMetricName("____")
// 2. Cinq arbres, de plus en plus profonds : la note sur le train, puis sur le test
for (p <- Seq(2, 5, 10, 20, 30)) {
  val arbre = new DecisionTreeClassifier().____(p).setMaxBins(300)
  val m = new Pipeline().setStages(Array(assC, arbre)).fit(____)
  val noteTrain = exa.evaluate(m.transform(trainC)) * 100
  val noteTest = exa.evaluate(m.transform(____)) * 100
  println(f"profondeur $p%2d : train = $noteTrain%.1f %%   test = $noteTest%.1f %%")
}

// ----- ce que vous devez obtenir -----
//   profondeur  2 : train = 57.4 %   test = 57.6 %
//   profondeur  5 : train = 62.1 %   test = 61.7 %
//   profondeur 10 : train = 63.6 %   test = 61.3 %
//   profondeur 20 : train = 78.6 %   test = 57.8 %
//   profondeur 30 : train = 94.7 %   test = 56.1 %
