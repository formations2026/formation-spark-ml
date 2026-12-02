// ================================================================================================
//  EXERCICE 3 - En SQL : les 3 heures les plus chères
//  Jour 1  ·  12 minutes  ·  niveau 2 sur 3  ·  Spark SQL : vue temporaire, AVG, GROUP BY, ORDER BY
// ================================================================================================
//  OBJECTIF : écrire en SQL la requête qui donne les 3 heures de départ au montant moyen le plus élevé.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-03-sql-heures-les-plus-cheres.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Pour interroger un DataFrame en SQL, on lui donne un nom : createOrReplaceTempView.
//    - La moyenne s'écrit AVG en SQL.
//    - Du plus grand au plus petit : DESC.
//
//  RÉPONSE : exercices/corriges/exercice-03-sql-heures-les-plus-cheres.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Ajouter l'heure de départ, puis donner un nom SQL au tableau
trips.withColumn("heure", hour(col("tpep_pickup_datetime"))).____("courses")
// 2. La requête
spark.sql("""
  SELECT heure, ROUND(____(total_amount), 2) AS montant_moyen, COUNT(*) AS courses
  FROM courses
  ____ heure
  ORDER BY montant_moyen ____
  LIMIT 3""").show()

// ----- ce que vous devez obtenir -----
//   heure 3 | 28.18 $ | 751 courses
//   heure 7 | 27.77 $ | 5689 courses
//   heure 14 | 27.69 $ | 6470 courses
