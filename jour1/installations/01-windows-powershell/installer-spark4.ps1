<#
  Installation automatique - Formation Spark 4 & Machine Learning (Windows 10 / 11)

  Ce script installe ce qui manque (Java 17, Python 3.13, Git), recupere le depot de la formation,
  installe Spark 4 dans un environnement isole (.venv) et verifie que tout fonctionne.
  Il ne modifie aucune variable systeme et ne touche pas a un Spark deja installe.

  Lancer (PowerShell) :
      Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
      .\installer-spark4.ps1
  Options :
      .\installer-spark4.ps1 -Dossier D:\cours -Branche participants

  Les messages sont sans accents : c'est voulu, pour s'afficher correctement dans tous les PowerShell.
#>
param(
    [string]$Dossier = "C:\formation",
    [string]$Branche = "participants",
    [string]$Depot   = "https://github.com/formations2026/formation-spark-ml.git"
)

function Titre($t) { Write-Host ""; Write-Host "=== $t ===" -ForegroundColor Cyan }
function Ok($t)    { Write-Host "  [OK] $t" -ForegroundColor Green }
function Info($t)  { Write-Host "  $t" }
function Echec($t) { throw $t }

function Rafraichir-Path {
    # Un programme installe pendant le script n'est visible qu'apres relecture du PATH
    $env:Path = [Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [Environment]::GetEnvironmentVariable("Path", "User")
    $jh = [Environment]::GetEnvironmentVariable("JAVA_HOME", "Machine")
    if ($jh) { $env:JAVA_HOME = $jh }
}

function Installer-Winget($id, $nom) {
    if (-not (Get-Command winget -ErrorAction SilentlyContinue)) {
        Echec "$nom est absent et 'winget' n'existe pas sur ce poste. Installez $nom a la main (guide Word, etapes 1 a 3), puis relancez ce script."
    }
    Info "Installation de $nom... (Windows peut demander votre accord dans une fenetre)"
    winget install -e --id $id --accept-source-agreements --accept-package-agreements --silent | Out-Host
    Rafraichir-Path
}

function Version-Java {
    if (-not (Get-Command java -ErrorAction SilentlyContinue)) { return 0 }
    $l = (cmd /c "java -version 2>&1" | Out-String)
    if ($l -match 'version "(\d+)(?:\.(\d+))?') {
        if ($Matches[1] -eq "1") { return [int]$Matches[2] } else { return [int]$Matches[1] }
    }
    return 0
}

function Trouver-Python {
    # Python 3.10 a 3.13, de preference le plus recent
    $test = "import sys; ok = (3, 10) <= sys.version_info[:2] <= (3, 13); print(sys.executable if ok else '')"
    $essais = @()
    if (Get-Command py -ErrorAction SilentlyContinue) {
        foreach ($v in "3.13", "3.12", "3.11", "3.10") { $essais += , @("py", "-$v") }
    }
    if (Get-Command python -ErrorAction SilentlyContinue) { $essais += , @("python") }
    foreach ($e in $essais) {
        $exe = $null
        try {
            if ($e.Count -eq 2) { $exe = & $e[0] $e[1] -c $test 2>$null } else { $exe = & $e[0] -c $test 2>$null }
        } catch { $exe = $null }
        if ($LASTEXITCODE -eq 0 -and $exe -and (Test-Path "$exe".Trim())) { return "$exe".Trim() }
    }
    return $null
}

function Installer-Formation {
    Write-Host ""
    Write-Host "Formation Spark 4 & Machine Learning - installation automatique" -ForegroundColor Cyan
    Write-Host "Duree : 5 a 15 minutes selon votre connexion. Ne fermez pas cette fenetre."

    Titre "0/7  Dossier d'installation"
    if ($Dossier -match '[^\x21-\x7E]') {
        Echec "Le dossier '$Dossier' contient un espace ou un accent : Spark ne le supporte pas bien sous Windows. Relancez avec  -Dossier C:\formation"
    }
    New-Item -ItemType Directory -Force $Dossier | Out-Null
    Ok "Dossier : $Dossier"

    Titre "1/7  Java 17 ou plus"
    $j = Version-Java
    if ($j -lt 17) {
        if ($j -gt 0) { Info "Java $j trouve : trop ancien pour Spark 4." }
        Installer-Winget "EclipseAdoptium.Temurin.17.JDK" "Java 17 (Temurin)"
        $j = Version-Java
    }
    if ($j -lt 17) { Echec "Java 17 n'est pas disponible. Fermez cette fenetre, ouvrez un nouveau PowerShell et relancez le script. Si cela se repete : guide Word, etape 1." }
    Ok "Java $j"

    Titre "2/7  Python 3.10 a 3.13"
    $python = Trouver-Python
    if (-not $python) {
        Installer-Winget "Python.Python.3.13" "Python 3.13"
        $python = Trouver-Python
    }
    if (-not $python) { Echec "Python n'est pas disponible. Fermez cette fenetre, ouvrez un nouveau PowerShell et relancez le script. Si cela se repete : guide Word, etape 2." }
    Ok "Python : $python"

    Titre "3/7  Git"
    if (-not (Get-Command git -ErrorAction SilentlyContinue)) { Installer-Winget "Git.Git" "Git" }
    if (-not (Get-Command git -ErrorAction SilentlyContinue)) { Echec "Git n'est pas disponible. Fermez cette fenetre, ouvrez un nouveau PowerShell et relancez le script. Si cela se repete : guide Word, etape 3." }
    Ok (git --version)

    Titre "4/7  Depot de la formation"
    $racine = Join-Path $Dossier "formation-spark-ml"
    if (Test-Path (Join-Path $racine ".git")) {
        Info "Le depot existe deja : mise a jour."
        git -C $racine pull --ff-only | Out-Host
    } else {
        git clone -b $Branche $Depot $racine | Out-Host
        if ($LASTEXITCODE -ne 0) { Echec "Le clonage a echoue (reseau, proxy ?). Verifiez l'acces a github.com." }
    }
    if (-not (Test-Path (Join-Path $racine "requirements.txt"))) { Echec "Le depot est incomplet dans $racine." }
    Ok "Depot : $racine"

    Titre "5/7  Spark 4 dans un environnement isole (.venv) - le plus long"
    $py = Join-Path $racine ".venv\Scripts\python.exe"
    if (-not (Test-Path $py)) {
        & $python -m venv (Join-Path $racine ".venv")
        if ($LASTEXITCODE -ne 0 -or -not (Test-Path $py)) { Echec "La creation de l'environnement .venv a echoue." }
    }
    & $py -m pip install --disable-pip-version-check -r (Join-Path $racine "requirements.txt") | Out-Host
    if ($LASTEXITCODE -ne 0) { Echec "pip install a echoue (proxy, pare-feu ?). Essayez un autre reseau, ou prevenez le formateur." }
    $v = (& $py -c "import pyspark; print(pyspark.__version__)")
    if ("$v" -notlike "4.*") { Echec "Version de Spark inattendue : $v" }
    Ok "Spark $v installe"

    Titre "6/7  Reglages du terminal (uniquement pour cette fenetre)"
    Set-Location $racine
    $env:VIRTUAL_ENV          = Join-Path $racine ".venv"
    $env:Path                 = (Join-Path $racine ".venv\Scripts") + ";" + $env:Path
    $env:SPARK_HOME           = (& $py -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
    $env:PYSPARK_PYTHON       = $py
    $env:SPARK_LOCAL_HOSTNAME = "localhost"
    $env:PYTHONIOENCODING     = "utf-8"
    chcp 65001 | Out-Null
    Ok "SPARK_HOME = $env:SPARK_HOME"

    Titre "7/7  Verification complete (1 a 2 minutes, les lignes WARN sont normales)"
    & $py scripts\check_env.py
    $code = $LASTEXITCODE

    Write-Host ""
    if ($code -eq 0) {
        Write-Host "INSTALLATION REUSSIE." -ForegroundColor Green
        Write-Host ""
        Write-Host "Cette fenetre est prete. Tapez :   spark-shell"
        Write-Host ""
        Write-Host "Les prochaines fois, dans un nouveau PowerShell :"
        Write-Host "    cd $racine"
        Write-Host "    .\jour1\installations\01-windows-powershell\ouvrir-terminal-spark4.ps1"
        Write-Host "    spark-shell"
    } else {
        Write-Host "L'installation est faite, mais la verification signale un probleme (lignes commencant par une croix)." -ForegroundColor Yellow
        Write-Host "Envoyez le contenu de cette fenetre au formateur."
    }
}

try { Installer-Formation }
catch {
    Write-Host ""
    Write-Host "  [ECHEC] $($_.Exception.Message)" -ForegroundColor Red
    Write-Host ""
    Write-Host "Installation interrompue. Si le message ne suffit pas, envoyez le contenu de cette fenetre au formateur."
}
