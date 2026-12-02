// ================================================================================================
//  EXERCICE 14 (CORRIGÉ) - Joindre un flux à une table
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  jointure flux-statique, agrégation en continu
// ================================================================================================
//  OBJECTIF : rattacher à chaque course du flux le nom de son arrondissement (une table qui ne change pas), puis suivre le chiffre d'affaires par arrondissement.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-14-flux-joint-a-une-table.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
val zones = spark.read.option("header", "true").option("inferSchema", "true").csv("data/taxi_zone_lookup.csv")

// 1. La table statique : numéro de zone et arrondissement
val zonesB = zones.select(col("LocationID").as("PULocationID"), col("Borough"))
// 2. Chaque course du flux reçoit son arrondissement
val enrichi = flux.join(zonesB, "PULocationID")
// 3. Chiffre d'affaires et nombre de courses par arrondissement, recalculés à chaque paquet
val q = (enrichi.groupBy("Borough")
  .agg(round(sum("total_amount"), 2).as("chiffre"), count("*").as("courses"))
  .writeStream.format("memory").queryName("par_borough").outputMode("complete")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
spark.sql("SELECT * FROM par_borough ORDER BY chiffre DESC").show()

// ----- ce que vous devez obtenir -----
//   Manhattan | 298295.33 | 11880
//   Queens | 76463.94 | 1553
//   Brooklyn | 21337.3 | 989
//   Bronx | 8658.08 | 365   ·   Staten Island | 4175.74 | 195   ·   EWR | 224.46 | 10

// ----- à comprendre -----
//   La table des zones est lue une seule fois ; chaque paquet du flux est joint à elle.
//   Les 6 arrondissements totalisent 14 992 courses : tout le flux du simulateur.
//   Le Queens rapporte beaucoup pour peu de courses : ce sont les trajets vers les aéroports.
