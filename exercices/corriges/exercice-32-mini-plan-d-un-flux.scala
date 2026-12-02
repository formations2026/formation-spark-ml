// ================================================================================================
//  EXERCICE 32 (CORRIGÉ) - Mini : le plan d'un flux, et son état
//  Jour 3  ·  5 minutes  ·  niveau 2 sur 3  ·  explain sur un flux, StateStoreSave
// ================================================================================================
//  OBJECTIF : afficher le plan d'une agrégation sur un flux et y repérer l'endroit où Spark garde ses compteurs entre deux paquets.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-32-mini-plan-d-un-flux.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// Le plan d'un comptage par zone sur le flux : chercher StateStoreRestore et StateStoreSave
flux.groupBy("PULocationID").count().explain()

// ----- ce que vous devez obtenir -----
//   StateStoreRestore puis StateStoreSave, entre deux HashAggregate

// ----- à comprendre -----
//   StateStoreRestore relit les compteurs du paquet précédent, StateStoreSave les enregistre pour le suivant.
//   C'est ce qui permet d'additionner d'un paquet à l'autre, et ce que le checkpoint sauvegarde.
