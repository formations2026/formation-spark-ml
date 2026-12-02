// ================================================================================================
//  EXERCICE 28 - Mini : lancer, puis arrêter un flux
//  Jour 3  ·  6 minutes  ·  niveau 2 sur 3  ·  Trigger.ProcessingTime, stop, spark.streams.active
// ================================================================================================
//  OBJECTIF : lancer une requête qui tourne sans fin (un paquet toutes les 5 secondes), puis l'arrêter proprement.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (3 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-28-mini-arreter-un-flux.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Un paquet à intervalle fixe : Trigger.ProcessingTime("5 seconds").
//    - Pour arrêter une requête : stop().
//    - Les requêtes en cours sont dans spark.streams.active.
//
//  RÉPONSE : exercices/corriges/exercice-28-mini-arreter-un-flux.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Un paquet toutes les 5 secondes, sans fin
val q = (flux.writeStream.format("noop")
  .trigger(Trigger.____("5 seconds")).start())
// 2. Laisser tourner 10 secondes, puis regarder les requêtes actives
q.awaitTermination(10000)
spark.streams.____.length
// 3. Arrêter, puis vérifier
q.____()
q.isActive

// ----- ce que vous devez obtenir -----
//   q.awaitTermination(10000) : false (la requête tourne encore)
//   spark.streams.active.length : 1
//   q.isActive après stop : false
