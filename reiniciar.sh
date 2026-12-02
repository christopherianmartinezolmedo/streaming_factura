#!/bin/bash
# Deja el proyecto en su estado inicial: set1 en ENTRADA, set2 y set3 en DATOS_TMP, sin salidas ni checkpoints
cd "$(dirname "$0")"
mkdir -p ENTRADA DATOS_TMP
for n in 2 3; do [ -f ENTRADA/Invoice-set$n.json ] && mv ENTRADA/Invoice-set$n.json DATOS_TMP/; done
[ -f ENTRADA/Invoice-set1.json ] || unzip -o -q ZIP/invoices.zip Invoice-set1.json -d ENTRADA
rm -rf SALIDA SALIDA_BATCH SALIDA_UI SALIDA_CHK2 chk-point-dir chk-ui chk-nuevo ENTRADA_ARCH ARCHIVADO
