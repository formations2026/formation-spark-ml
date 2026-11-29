<#
  Prepare un terminal PowerShell pour la formation : Spark 4 du .venv, a la racine du depot.
  A lancer dans chaque nouveau PowerShell, depuis le dossier du depot :
      .\jour1\installations\01-windows-powershell\ouvrir-terminal-spark4.ps1
      spark-shell
  Rien n'est modifie sur le poste : les reglages disparaissent a la fermeture de la fenetre.
#>
$racine = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
$py = Join-Path $racine ".venv\Scripts\python.exe"
if (-not (Test-Path $py)) {
    Write-Host "L'environnement .venv est absent. Lancez d'abord installer-spark4.ps1 (meme dossier)." -ForegroundColor Red
    return
}
Set-Location $racine
$env:VIRTUAL_ENV          = Join-Path $racine ".venv"
$env:Path                 = (Join-Path $racine ".venv\Scripts") + ";" + $env:Path
$env:SPARK_HOME           = (& $py -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
$env:PYSPARK_PYTHON       = $py
$env:SPARK_LOCAL_HOSTNAME = "localhost"
$env:PYTHONIOENCODING     = "utf-8"
chcp 65001 | Out-Null
$v = (& $py -c "import pyspark; print(pyspark.__version__)")
Write-Host "Terminal pret : Spark $v, dossier $racine" -ForegroundColor Green
Write-Host "Tapez :  spark-shell      (Spark UI : http://localhost:4040)"
