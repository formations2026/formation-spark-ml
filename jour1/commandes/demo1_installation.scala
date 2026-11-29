// Démonstration 1 – premier test de Spark 4 dans spark-shell
// Dans spark-shell, à la racine du dépôt :   :load jour1/commandes/demo1_installation.scala
println(s"Spark ${spark.version}, Scala ${scala.util.Properties.versionNumberString}, master ${sc.master}")
println(s"Spark UI : ${sc.uiWebUrl.getOrElse("?")}")
println(s"count = ${spark.range(1000000L).count()}")
