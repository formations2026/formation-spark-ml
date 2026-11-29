# Versions conseillées et commandes

## Versions

| Outil | Version conseillée | Acceptée | Vérifier |
|---|---|---|---|
| Python | **3.13** | 3.10 à 3.13 | `python --version` (Windows : `py --version`) |
| Java (JDK) | **17** | 17 ou 21 | `java -version` |
| Spark | **4.3.0** (paquet `pyspark`) | toute version 4.x | `spark-shell --version` |
| Scala | **2.13** (livré avec Spark 4) | – | affiché par `spark-shell --version` |
| Git | récente | – | `git --version` |

## Installer les outils

Windows (PowerShell) :

```powershell
winget install Python.Python.3.13
winget install EclipseAdoptium.Temurin.17.JDK
winget install Git.Git
```

Ubuntu, Debian, WSL2 :

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip openjdk-17-jdk git
```

macOS (Homebrew) :

```bash
brew install python@3.13 git
brew install --cask temurin@17
```

## Installer Spark 4 dans le dépôt

Windows (PowerShell) :

```powershell
git clone -b participants https://github.com/formations2026/formation-spark-ml.git
cd formation-spark-ml
py -3.13 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Linux, WSL2, macOS :

```bash
git clone -b participants https://github.com/formations2026/formation-spark-ml.git
cd formation-spark-ml
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## À chaque nouveau terminal

Windows (PowerShell) :

```powershell
.venv\Scripts\Activate.ps1
$env:SPARK_HOME = python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
chcp 65001
```

Linux, WSL2, macOS :

```bash
source .venv/bin/activate
export SPARK_HOME=$(python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
export SPARK_LOCAL_HOSTNAME=localhost
```

## Vérifier et lancer

```bash
pip show pyspark
python scripts/check_env.py
spark-shell
```
