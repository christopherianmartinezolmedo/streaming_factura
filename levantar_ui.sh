#!/bin/bash
# Levanta el streaming de facturas con la UI en http://localhost:4043 (contenedor en segundo plano)
cd "$(dirname "$0")"
docker rm -f facturas-ui >/dev/null 2>&1
docker run -d --name facturas-ui --user "$(id -u):$(id -g)" -v /etc/passwd:/etc/passwd:ro -e HOME=/tmp -p 4043:4043 -v "$PWD":/work dataframes-spark python spark_ui_facturas.py
echo "Abre http://localhost:4043 en ~30 s. Para apagar: docker rm -f facturas-ui"
echo "Para simular facturas nuevas: mv DATOS_TMP/Invoice-set2.json ENTRADA/"
