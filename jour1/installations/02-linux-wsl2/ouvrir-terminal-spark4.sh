# Prépare un terminal pour la formation : Spark 4 du .venv, à la racine du dépôt.
# À « sourcer » dans chaque nouveau terminal, depuis le dossier du dépôt :
#     source jour1/installations/02-linux-wsl2/ouvrir-terminal-spark4.sh
#     spark-shell
_racine="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." && pwd)"
if [ ! -x "$_racine/.venv/bin/python" ]; then
  echo "L'environnement .venv est absent. Lancez d'abord : bash jour1/installations/02-linux-wsl2/installer-spark4.sh"
else
  cd "$_racine" || return
  # shellcheck disable=SC1091
  . "$_racine/.venv/bin/activate"
  SPARK_HOME="$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')"; export SPARK_HOME
  export SPARK_LOCAL_HOSTNAME=localhost
  echo "Terminal prêt : Spark $(python -c 'import pyspark; print(pyspark.__version__)'), dossier $_racine"
  echo "Tapez :  spark-shell      (Spark UI : http://localhost:4040)"
fi
unset _racine
