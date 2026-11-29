<#
  Ouvre spark-shell avec le Spark 4 de la formation, quel que soit le Spark deja installe sur le poste.
  A lancer depuis n'importe quel dossier, dans PowerShell (pas dans l'invite de commandes cmd) :
      C:\formation\formation-spark-ml\spark4.ps1
  ou, depuis la racine du depot :
      .\spark4.ps1
  Ce script prepare le terminal (Spark 4 du .venv, racine du depot) puis lance spark-shell.
  Les options sont transmises a spark-shell :   .\spark4.ps1 --master "local[2]"
#>
$racine = $PSScriptRoot
. (Join-Path $racine "jour1\installations\01-windows-powershell\ouvrir-terminal-spark4.ps1")
if (-not (Test-Path (Join-Path $racine ".venv\Scripts\python.exe"))) { return }
$v = (& (Join-Path $racine ".venv\Scripts\python.exe") -c "import pyspark; print(pyspark.__version__)")
if ("$v" -notlike "4.*") { Write-Host "Version de Spark inattendue dans le .venv : $v" -ForegroundColor Red; return }
Write-Host "Lancement de spark-shell (Spark $v)..." -ForegroundColor Green
spark-shell @args
