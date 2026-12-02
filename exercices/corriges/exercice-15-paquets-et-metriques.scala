// ================================================================================================
//  EXERCICE 15 (CORRIGÉ) - Combien de paquets ? Les métriques d'un flux
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  maxFilesPerTrigger, Trigger.AvailableNow, recentProgress
// ================================================================================================
//  OBJECTIF : régler la taille des paquets, puis lire dans les métriques de la requête combien de paquets ont été traités et combien de lignes chacun contenait.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-15-paquets-et-metriques.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
val schema = spark.read.parquet("data/trips.parquet").schema
def vider(d: String) = new scala.reflect.io.Directory(new java.io.File(d)).deleteRecursively()
vider("exercices/out/cp15")

// 1. Le flux : 5 fichiers par paquet (le simulateur en a déposé 30)
val flux5 = spark.readStream.schema(schema).option("maxFilesPerTrigger", 5).json("stream/courses")
// 2. Lire tout le flux sans rien écrire : le format noop ne garde rien, on mesure seulement
val q = (flux5.writeStream.format("noop").option("checkpointLocation", "exercices/out/cp15")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 3. Combien de paquets ? Combien de lignes dans chacun ?
q.recentProgress.length
q.recentProgress.map(_.numInputRows).mkString(" ")

// ----- ce que vous devez obtenir -----
//   q.recentProgress.length : 6
//   lignes par paquet : 2491 2498 2504 2496 2497 2506

// ----- à comprendre -----
//   30 fichiers, 5 par paquet : 6 paquets. Leurs lignes additionnées font les 14 992 courses.
//   Chaque élément de recentProgress décrit un paquet : numéro, durée, lignes lues, débit.
//   Le format noop lit tout et n'écrit rien : pratique pour mesurer la vitesse de lecture.
