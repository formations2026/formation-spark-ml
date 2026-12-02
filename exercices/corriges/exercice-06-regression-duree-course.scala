// ================================================================================================
//  EXERCICE 6 (CORRIGÉ) - Prédire la durée d'une course
//  Jour 2  ·  15 minutes  ·  niveau 2 sur 3  ·  Pipeline, VectorAssembler, LinearRegression, RMSE
// ================================================================================================
//  OBJECTIF : entraîner un modèle qui estime la durée d'une course en minutes, à partir de sa distance et de l'heure de départ.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-06-regression-duree-course.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.LinearRegression
import org.apache.spark.ml.evaluation.RegressionEvaluator
val trips = spark.read.parquet("data/trips.parquet")
// la durée en minutes = (heure d'arrivée - heure de départ) / 60 ; on écarte les durées impossibles
val df = (trips.filter("trip_distance > 0")
  .withColumn("heure", hour(col("tpep_pickup_datetime")))
  .withColumn("duree", (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60)
  .filter("duree > 0 AND duree < 180"))

// 1. 80 % pour apprendre, 20 % pour vérifier
val Array(train, test) = df.randomSplit(Array(0.8, 0.2), seed = 42)
// 2. Rassembler les deux features dans une colonne
val assembleur = (new VectorAssembler()
  .setInputCols(Array("trip_distance", "heure")).setOutputCol("features"))
// 3. Le pipeline : préparation + régression linéaire, entraîné sur le train
val modele = (new Pipeline()
  .setStages(Array(assembleur, new LinearRegression().setLabelCol("duree")))
  .fit(train))
// 4. Prédire sur le test, puis mesurer l'erreur typique
val pred = modele.transform(test)
val erreur = new RegressionEvaluator().setLabelCol("duree").setMetricName("rmse").evaluate(pred)
println(f"RMSE = $erreur%.2f minutes")

// ----- ce que vous devez obtenir -----
//   RMSE = 4.76 minutes

// ----- à comprendre -----
//   Le modèle se trompe d'environ 5 minutes sur la durée d'une course.
//   Il a appris sur 95 462 courses et il est noté sur 24 074 autres, jamais vues.
//   duree est le label : c'est ce que l'on veut deviner. trip_distance et heure sont les features.
