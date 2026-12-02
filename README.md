# Streaming Facturas
- `invoices.ipynb`: notebook ejecutado (batch, streaming con trigger/maxFilesPerTrigger, checkpoint, cleanSource)
- `Practica_Streaming_Facturas.pdf`: reporte paso a paso (fuente: `main.tex`, portada UPQ)
- `ENTRADA/` y `DATOS_TMP/`: dataset de facturas (mover archivos de DATOS_TMP a ENTRADA para simular llegadas)
- `./levantar_ui.sh`: levanta Spark UI en http://localhost:4043 (apagar: `docker rm -f facturas-ui`)
- `./reiniciar.sh`: restaura el estado inicial de las carpetas
- Imagen Docker: `dataframes-spark` (Dockerfile).
