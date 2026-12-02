// ================================================================================================
//  EXERCICE 11 - Des fenêtres d'une heure, avec un watermark
//  Jour 3  ·  15 minutes  ·  niveau 3 sur 3  ·  withWatermark, window, mode append, checkpoint
// ================================================================================================
//  OBJECTIF : compter les courses et le chiffre d'affaires heure par heure sur le flux, et écrire le résultat en Parquet.
//
//  À FAIRE APRÈS L'EXERCICE 10, DANS LA MÊME SESSION spark-shell (il réutilise ses variables).
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-11-fenetres-une-heure.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le délai d'attente des retardataires se déclare avec withWatermark.
//    - Regrouper par tranche de temps : window(colonne, durée).
//    - Écrire seulement les fenêtres terminées : le mode append.
//    - Pour reprendre après une panne, Spark note où il en est : checkpointLocation.
//
//  RÉPONSE : exercices/corriges/exercice-11-fenetres-une-heure.scala
// ================================================================================================

// ----- à compléter -----
// 1. Par heure : nombre de courses et chiffre d'affaires
val parHeure = (flux.withColumn("ts", col("tpep_pickup_datetime").cast("timestamp"))
  .____("ts", "10 minutes")
  .groupBy(____(col("ts"), "1 hour"))
  .agg(count("*").as("courses"), round(sum("total_amount"), 2).as("chiffre")))
// 2. Repartir de zéro (pour pouvoir relancer l'exercice)
for (d <- Seq("exercices/out/par_heure", "exercices/out/cp_par_heure")) {
  new scala.reflect.io.Directory(new java.io.File(d)).deleteRecursively()
}
// 3. Écrire les fenêtres terminées en Parquet
val q2 = (parHeure.writeStream.outputMode("____").format("parquet")
  .option("path", "exercices/out/par_heure").option("____", "exercices/out/cp_par_heure")
  .trigger(Trigger.AvailableNow()).start())
q2.awaitTermination()
// 4. Les 5 heures les plus chargées
(spark.read.parquet("exercices/out/par_heure").orderBy(desc("courses"))
  .select(date_format(col("window.start"), "dd/MM HH:mm").as("heure"), col("courses"), col("chiffre"))
  .show(5))

// ----- ce que vous devez obtenir -----
//   15/01 18:00 | 303 courses | 8650.19 $
//   17/01 18:00 | 297 courses | 7844.61 $
//   18/01 19:00 | 287 courses | 7783.34 $
//   puis 16/01 19:00 (284) et 16/01 17:00 (284)
