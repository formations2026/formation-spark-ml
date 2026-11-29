#!/usr/bin/env bash
# Ouvre spark-shell avec le Spark 4 de la formation, quel que soit le Spark déjà installé sur le poste.
# Depuis la racine du dépôt :   bash spark4.sh          (les options sont transmises : bash spark4.sh --master "local[2]")
racine="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
. "$racine/jour1/installations/02-linux-wsl2/ouvrir-terminal-spark4.sh"
[ -x "$racine/.venv/bin/python" ] || exit 1
echo "Lancement de spark-shell (Spark $(python -c 'import pyspark; print(pyspark.__version__)'))…"
exec spark-shell "$@"
