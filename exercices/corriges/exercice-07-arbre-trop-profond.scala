// ================================================================================================
//  EXERCICE 7 (CORRIGÉ) - Un arbre trop profond apprend par cœur
//  Jour 2  ·  15 minutes  ·  niveau 3 sur 3  ·  DecisionTreeClassifier, exactitude, sur-apprentissage
// ================================================================================================
//  OBJECTIF : voir le sur-apprentissage de ses propres yeux, en comparant la part de bonnes réponses sur le train et sur le test pour 5 profondeurs d'arbre.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-07-arbre-trop-profond.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
val trips = spark.read.parquet("data/trips.parquet")

// 1. Paiements par carte ; label = 1 si pourboire, 0 sinon
val dfc = (trips.filter("trip_distance > 0 AND payment_type = 1")
  .withColumn("heure", hour(col("tpep_pickup_datetime")))
  .withColumn("label", (col("tip_amount") > 0).cast("double")))
val Array(trainC, testC) = dfc.randomSplit(Array(0.8, 0.2), seed = 7)
val assC = (new VectorAssembler()
  .setInputCols(Array("trip_distance", "heure", "passenger_count", "PULocationID"))
  .setOutputCol("features"))
val exa = new MulticlassClassificationEvaluator().setMetricName("accuracy")
// 2. Cinq arbres, de plus en plus profonds : la note sur le train, puis sur le test
for (p <- Seq(2, 5, 10, 20, 30)) {
  val arbre = new DecisionTreeClassifier().setMaxDepth(p).setMaxBins(300)
  val m = new Pipeline().setStages(Array(assC, arbre)).fit(trainC)
  val noteTrain = exa.evaluate(m.transform(trainC)) * 100
  val noteTest = exa.evaluate(m.transform(testC)) * 100
  println(f"profondeur $p%2d : train = $noteTrain%.1f %%   test = $noteTest%.1f %%")
}

// ----- ce que vous devez obtenir -----
//   profondeur  2 : train = 57.4 %   test = 57.6 %
//   profondeur  5 : train = 62.1 %   test = 61.7 %
//   profondeur 10 : train = 63.6 %   test = 61.3 %
//   profondeur 20 : train = 78.6 %   test = 57.8 %
//   profondeur 30 : train = 94.7 %   test = 56.1 %

// ----- à comprendre -----
//   Sur le train, la note monte sans cesse : 57 %, puis 95 % à la profondeur 30. L'arbre retient ses exemples un par un.
//   Sur le test, elle plafonne à 61,7 % (profondeur 5), puis redescend à 56,1 % : ce qu'il a retenu ne vaut pas pour de nouvelles courses.
//   La bonne profondeur est celle qui donne la meilleure note sur le test, jamais sur le train.
