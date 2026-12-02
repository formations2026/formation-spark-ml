// ================================================================================================
//  EXERCICE 10 - Un flux : les courses par paiement
//  Jour 3  ·  15 minutes  ·  niveau 2 sur 3  ·  readStream, isStreaming, outputMode, start
// ================================================================================================
//  OBJECTIF : lire les fichiers du simulateur comme un flux, et afficher un compteur par mode de paiement qui se met à jour à chaque paquet.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (5 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-10-premier-flux-par-paiement.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - La structure des données se demande au fichier Parquet : .schema
//    - Pour un flux, on n'écrit pas read mais readStream.
//    - Un compteur complet réaffiché à chaque paquet : le mode complete.
//    - Rien ne démarre tant qu'on n'a pas écrit start().
//
//  RÉPONSE : exercices/corriges/exercice-10-premier-flux-par-paiement.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

// ----- à compléter -----
// 1. La structure des courses, empruntée au fichier Parquet
val schema = spark.read.parquet("data/trips.parquet").____
// 2. Le flux : les fichiers JSON du simulateur, 10 fichiers par paquet
val flux = spark.____.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
flux.____
// 3. Le compteur par mode de paiement, affiché dans la console
val q = (flux.groupBy("payment_type").count()
  .writeStream.outputMode("____").format("console")
  .trigger(Trigger.AvailableNow()).____())
q.awaitTermination()

// ----- ce que vous devez obtenir -----
//   flux.isStreaming : true
//   3 tableaux à la suite (Batch: 0, 1, 2) : un par paquet de 10 fichiers
//   dernier tableau : 1 -> 11309 | 2 -> 3234 | 3 -> 281 | 4 -> 168
