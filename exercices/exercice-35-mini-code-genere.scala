// ================================================================================================
//  EXERCICE 35 - Mini : le code que Spark génère (Tungsten)
//  Jour 3  ·  5 minutes  ·  niveau 2 sur 3  ·  Tungsten, whole-stage codegen, explain("codegen")
// ================================================================================================
//  OBJECTIF : voir combien de blocs de code Java Spark a générés pour une requête.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-35-mini-code-genere.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le mode d'explain qui montre le code généré : "codegen".
//    - Chaque bloc s'appelle un WholeStageCodegen subtree.
//
//  RÉPONSE : exercices/corriges/exercice-35-mini-code-genere.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Couper l'AQE : son plan n'est définitif qu'après l'exécution, explain n'y verrait aucun bloc
spark.conf.set("spark.sql.adaptive.enabled", "false")
// 2. Le code Java généré pour un filtre suivi d'un regroupement (lire la première ligne)
trips.filter("trip_distance > 10").groupBy("PULocationID").count().____("____")
// 3. Rétablir l'AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")

// ----- ce que vous devez obtenir -----
//   Found 2 WholeStageCodegen subtrees.
//   puis, pour chaque bloc, le code Java généré
