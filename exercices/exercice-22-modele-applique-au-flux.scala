// ================================================================================================
//  EXERCICE 22 - Appliquer un modèle à un flux
//  Jour 3  ·  15 minutes  ·  niveau 3 sur 3  ·  Pipeline entraîné en batch, transform sur un flux
// ================================================================================================
//  OBJECTIF : entraîner un petit modèle de pourboire sur l'historique, puis l'appliquer tel quel aux courses qui arrivent, et comparer taux prédit et taux réel.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-22-modele-applique-au-flux.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le classifieur le plus simple de Spark ML : LogisticRegression.
//    - On apprend avec fit, on prédit avec transform.
//    - La probabilité de la classe 1 : vector_to_array(col("probability"))(1).
//    - Une agrégation sans watermark s'écrit en mode complete.
//
//  RÉPONSE : exercices/corriges/exercice-22-modele-applique-au-flux.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.functions.vector_to_array
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
def preparer(df: org.apache.spark.sql.DataFrame) = (df.filter("payment_type = 1")
  .withColumn("label", (col("tip_amount") > 0).cast("double")))

// ----- à compléter -----
// 1. Entraîner sur l'historique (batch) : pourboire oui / non selon distance et passagers
val assembleur = (new VectorAssembler()
  .setInputCols(Array("trip_distance", "passenger_count")).setOutputCol("features"))
val historique = preparer(spark.read.parquet("data/trips.parquet"))
val modele = new Pipeline().setStages(Array(assembleur, new ____())).____(historique)
// 2. Le même modèle appliqué au flux : transform marche sur un flux comme sur une table
val pred = (modele.____(preparer(flux))
  .withColumn("p", vector_to_array(col("probability"))(1)))
// 3. Taux prédit (moyenne des probabilités) et taux réel, sur tout le flux
val q = (pred.agg(round(avg("p"), 3).as("predit"), round(avg("label"), 3).as("reel"),
    count("*").as("courses"))
  .writeStream.format("memory").queryName("suivi_ml").outputMode("____")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
spark.sql("SELECT * FROM suivi_ml").show()

// ----- ce que vous devez obtenir -----
//   predit | reel | courses
//   0.521  | 0.521 | 11309
