// ================================================================================================
//  EXERCICE 14 - Joindre un flux à une table
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  jointure flux-statique, agrégation en continu
// ================================================================================================
//  OBJECTIF : rattacher à chaque course du flux le nom de son arrondissement (une table qui ne change pas), puis suivre le chiffre d'affaires par arrondissement.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-14-flux-joint-a-une-table.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Une jointure s'écrit join, avec le nom de la colonne commune.
//    - Dans le flux, la zone de départ s'appelle PULocationID.
//    - L'arrondissement est dans la colonne Borough.
//    - Pour attendre la fin d'une requête : awaitTermination.
//
//  RÉPONSE : exercices/corriges/exercice-14-flux-joint-a-une-table.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

// ----- à compléter -----
// 1. La table statique : numéro de zone et arrondissement
val zonesB = zones.select(col("LocationID").as("PULocationID"), col("Borough"))
// 2. Chaque course du flux reçoit son arrondissement
val enrichi = flux.____(zonesB, "____")
// 3. Chiffre d'affaires et nombre de courses par arrondissement, recalculés à chaque paquet
val q = (enrichi.groupBy("____")
  .agg(round(sum("total_amount"), 2).as("chiffre"), count("*").as("courses"))
  .writeStream.format("memory").queryName("par_borough").outputMode("complete")
  .trigger(Trigger.AvailableNow()).start())
q.____()
spark.sql("SELECT * FROM par_borough ORDER BY chiffre DESC").show()

// ----- ce que vous devez obtenir -----
//   Manhattan | 298295.33 | 11880
//   Queens | 76463.94 | 1553
//   Brooklyn | 21337.3 | 989
//   Bronx | 8658.08 | 365   ·   Staten Island | 4175.74 | 195   ·   EWR | 224.46 | 10
