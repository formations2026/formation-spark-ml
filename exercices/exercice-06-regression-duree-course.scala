// ================================================================================================
//  EXERCICE 6 - Prédire la durée d'une course
//  Jour 2  ·  15 minutes  ·  niveau 2 sur 3  ·  Pipeline, VectorAssembler, LinearRegression, RMSE
// ================================================================================================
//  OBJECTIF : entraîner un modèle qui estime la durée d'une course en minutes, à partir de sa distance et de l'heure de départ.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (6 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-06-regression-duree-course.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Pour couper en 80 % / 20 % : randomSplit.
//    - La distance est dans la colonne trip_distance.
//    - On apprend avec fit sur le train, on prédit avec transform sur le test.
//    - L'erreur typique s'appelle rmse.
//
//  RÉPONSE : exercices/corriges/exercice-06-regression-duree-course.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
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

// ----- à compléter -----
// 1. 80 % pour apprendre, 20 % pour vérifier
val Array(train, test) = df.____(Array(0.8, 0.2), seed = 42)
// 2. Rassembler les deux features dans une colonne
val assembleur = (new VectorAssembler()
  .setInputCols(Array("____", "heure")).setOutputCol("features"))
// 3. Le pipeline : préparation + régression linéaire, entraîné sur le train
val modele = (new Pipeline()
  .setStages(Array(assembleur, new LinearRegression().____("duree")))
  .____(train))
// 4. Prédire sur le test, puis mesurer l'erreur typique
val pred = modele.____(test)
val erreur = new RegressionEvaluator().setLabelCol("duree").setMetricName("____").evaluate(pred)
println(f"RMSE = $erreur%.2f minutes")

// ----- ce que vous devez obtenir -----
//   RMSE = 4.76 minutes
