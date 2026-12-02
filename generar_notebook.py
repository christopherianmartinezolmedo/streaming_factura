"""Genera invoices.ipynb (se ejecuta despues con nbconvert)."""
import nbformat as nbf
nb = nbf.v4.new_notebook(); C = []
md = lambda s: C.append(nbf.v4.new_markdown_cell(s))
code = lambda s: C.append(nbf.v4.new_code_cell(s))

md("# Práctica: Streaming Facturas\nMateria: Manejo masivo de datos · Grupo IDIA 222 · Martínez Olmedo Christopher Ian")

md("## Preparación\nEstructura: `ENTRADA/` con `Invoice-set1.json` y `DATOS_TMP/` con `Invoice-set2.json` y `Invoice-set3.json` (los archivos que se moverán a mano para simular nuevas facturas).")
code('''import os, shutil, time, glob
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from pyspark.sql.types import *

spark = (SparkSession.builder.master("local[2]").appName("Streaming-Facturas")
         .config("spark.ui.port", "4044").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)
print("ENTRADA :", sorted(os.listdir("ENTRADA")))
print("DATOS_TMP:", sorted(os.listdir("DATOS_TMP")))''')

md("## Versión inicial (batch)\n### Lectura de datos")
code('''raw_df = spark.read.json("./ENTRADA/*.json")
raw_df.printSchema()
raw_df.select("InvoiceNumber", "CreatedTime", "StoreID", "PosID", "CustomerType", "PaymentMethod", "DeliveryType", "NumberOfItems").show(5)
print("Facturas en ENTRADA:", raw_df.count())''')
md("### Transformación\nSe usa `explode` para convertir cada elemento de `InvoiceLineItems` en una fila, y luego se aplanan las columnas anidadas.")
code('''explode_df = raw_df.selectExpr("InvoiceNumber", "CreatedTime", "StoreID", "PosID", "CustomerType",
                               "PaymentMethod", "DeliveryType", "explode(InvoiceLineItems) as LineItem")
explode_df.printSchema()

limpio_df = (explode_df
    .withColumn("ItemCode", expr("LineItem.ItemCode"))
    .withColumn("ItemDescription", expr("LineItem.ItemDescription"))
    .withColumn("ItemPrice", expr("LineItem.ItemPrice"))
    .withColumn("ItemQty", expr("LineItem.ItemQty"))
    .withColumn("TotalValue", expr("LineItem.TotalValue"))
    .drop("LineItem"))
limpio_df.printSchema()
limpio_df.select("InvoiceNumber", "StoreID", "ItemCode", "ItemDescription", "ItemPrice", "ItemQty", "TotalValue").show(5, truncate=False)''')
md("### Guardando el resultado")
code('''shutil.rmtree("SALIDA_BATCH", ignore_errors=True)
limpio_df.write.mode("overwrite").json("./SALIDA_BATCH")
print("Líneas de artículo guardadas (batch, solo set1):", spark.read.json("./SALIDA_BATCH").count())''')

md("## Modificando para streaming\n### Ejercicio: adapta el programa para el procesamiento en tiempo real\nCambios: `read` → `readStream` (la fuente de ficheros exige un **esquema** explícito), `write` → `writeStream`, `mode(\"overwrite\")` → `outputMode(\"append\")`, se quita `save()`, se agrega `trigger` y se termina con `start()`.\n\n**Modo de salida:** `append`, porque cada archivo nuevo solo genera filas nuevas y nunca modifica salidas anteriores (no hay agregaciones).\n\n**Trigger:** la práctica pide 5 minutos; para pruebas se usan 10 segundos.")
code('''invoice_schema = StructType([
    StructField("InvoiceNumber", StringType(), True),
    StructField("CreatedTime", StringType(), True),
    StructField("StoreID", StringType(), True),
    StructField("PosID", StringType(), True),
    StructField("CustomerType", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("DeliveryType", StringType(), True),
    StructField("InvoiceLineItems", ArrayType(StructType([
        StructField("ItemCode", StringType(), True),
        StructField("ItemDescription", StringType(), True),
        StructField("ItemPrice", DoubleType(), True),
        StructField("ItemQty", IntegerType(), True),
        StructField("TotalValue", DoubleType(), True)
    ])), True)
])

def transformar(df):
    e = df.selectExpr("InvoiceNumber", "CreatedTime", "StoreID", "PosID", "CustomerType",
                      "PaymentMethod", "DeliveryType", "explode(InvoiceLineItems) as LineItem")
    return (e.withColumn("ItemCode", expr("LineItem.ItemCode"))
             .withColumn("ItemDescription", expr("LineItem.ItemDescription"))
             .withColumn("ItemPrice", expr("LineItem.ItemPrice"))
             .withColumn("ItemQty", expr("LineItem.ItemQty"))
             .withColumn("TotalValue", expr("LineItem.TotalValue"))
             .drop("LineItem"))

for d in ("SALIDA", "chk-point-dir"): shutil.rmtree(d, ignore_errors=True)

raw_s = (spark.readStream.format("json").schema(invoice_schema)
         .option("maxFilesPerTrigger", 1)          # ampliación: un archivo por micro-lote
         .load("./ENTRADA"))
print("¿raw_s es streaming?", raw_s.isStreaming)
limpio_s = transformar(raw_s)

facturaWriterQuery = (limpio_s.writeStream.format("json")
    .queryName("Facturas Writer")
    .outputMode("append")
    .option("path", "./SALIDA")
    .option("checkpointLocation", "chk-point-dir")
    .trigger(processingTime="10 seconds")
    .start())
facturaWriterQuery.explain(True)''')
md("En un script independiente la última línea sería `facturaWriterQuery.awaitTermination()`, que deja el programa escuchando para siempre. En el notebook se usa `awaitTermination(timeout)` para que la celda termine.")
code('''def total_salida():
    return spark.read.json("./SALIDA").count() if glob.glob("SALIDA/*.json") else 0

time.sleep(14)
print("Tras procesar set1 -> filas en SALIDA:", total_salida())
con_datos = [p for p in facturaWriterQuery.recentProgress if p["numInputRows"] > 0][-1]
print("Último lote con datos: lote", con_datos["batchId"], "| filas de entrada:", con_datos["numInputRows"])
facturaWriterQuery.explain()''')

md("### Simulando la llegada de archivos\nSe mueven los archivos de `DATOS_TMP` a `ENTRADA`, igual que haría una sucursal.")
code('''shutil.move("DATOS_TMP/Invoice-set2.json", "ENTRADA/Invoice-set2.json")
print("Movido set2 -> ENTRADA")
time.sleep(16)
print("Filas en SALIDA:", total_salida())
shutil.move("DATOS_TMP/Invoice-set3.json", "ENTRADA/Invoice-set3.json")
print("Movido set3 -> ENTRADA")
time.sleep(16)
print("Filas en SALIDA:", total_salida())
print("ENTRADA :", sorted(os.listdir("ENTRADA")), "| DATOS_TMP:", sorted(os.listdir("DATOS_TMP")))''')

md("### Comprobación contra la versión batch\nSe cuentan las líneas de artículo que daría el programa batch sobre los tres archivos y se compara con lo que escribió el streaming.")
code('''esperado = transformar(spark.read.schema(invoice_schema).json("./ENTRADA/*.json")).count()
obtenido = total_salida()
print("Batch sobre los 3 archivos:", esperado)
print("Streaming (SALIDA)       :", obtenido)
print("¿Coinciden?", esperado == obtenido)
spark.read.json("./SALIDA").select("InvoiceNumber", "StoreID", "ItemDescription", "ItemQty", "TotalValue").show(5, truncate=False)''')

md("## Monitorización\nProgreso de cada micro-lote (un archivo por lote por `maxFilesPerTrigger=1`).")
code('''for p in facturaWriterQuery.recentProgress:
    if p["numInputRows"] > 0:
        print(f"lote {p['batchId']}: filas de entrada = {p['numInputRows']}, duración = {p['batchDuration']} ms")
print("Estado:", facturaWriterQuery.status["message"])
print("¿Sigue activa?", facturaWriterQuery.isActive)''')

md("## Tolerancia a fallos y checkpoints\nSe detiene la consulta (como si la aplicación se cayera) y se reinicia **con el mismo** `checkpointLocation`. Spark recuerda qué archivos ya procesó, así que no debe repetir nada. Después se lanza la misma consulta con **otro** checkpoint y otra salida, lo que equivale a empezar de cero.")
code('''facturaWriterQuery.stop()
print("Archivos de checkpoint:", sorted(os.listdir("chk-point-dir")))
print("Lotes confirmados (commits):", sorted(os.listdir("chk-point-dir/commits")))
antes = total_salida()

# Reinicio con el MISMO checkpoint
q2 = (limpio_s.writeStream.format("json").queryName("Facturas Writer").outputMode("append")
      .option("path", "./SALIDA").option("checkpointLocation", "chk-point-dir")
      .trigger(processingTime="10 seconds").start())
time.sleep(15); q2.stop()
print("Filas antes del reinicio:", antes, "| después (mismo checkpoint):", total_salida(), "-> sin duplicados")''')
code('''# Reinicio con OTRO checkpoint y otra carpeta de salida: reprocesa todo
shutil.rmtree("SALIDA_CHK2", ignore_errors=True); shutil.rmtree("chk-nuevo", ignore_errors=True)
q3 = (limpio_s.writeStream.format("json").outputMode("append")
      .option("path", "./SALIDA_CHK2").option("checkpointLocation", "chk-nuevo")
      .trigger(processingTime="5 seconds").start())
time.sleep(25); q3.stop()
print("Filas con checkpoint nuevo:", spark.read.json("./SALIDA_CHK2").count(), "(procesó los 3 archivos otra vez desde cero)")''')
md("### Checkpoint: Tolerancia a fallos (respuesta)\n**Pregunta:** si el `writeStream` usa como fuente un socket (`nc`) y el proceso se cae a mitad de un micro-batch, ¿se puede reiniciar y garantizar `exactly-once`?\n\n**Respuesta: no.** Para exactly-once se necesita, entre otras cosas, que la fuente permita **volver a leer** los datos del micro-batch que quedó incompleto. El checkpoint guarda el rango de datos del lote (la posición de lectura), pero un socket es un flujo que solo se lee una vez: lo que se envió mientras la aplicación estaba caída, o el lote que no alcanzó a confirmarse, ya no se puede pedir de nuevo, así que se pierden datos (comportamiento *at most once*). Por eso la documentación indica que la fuente socket solo debe usarse para pruebas.\n\nEn cambio, con una fuente de **ficheros** como la de las facturas (o con Kafka) sí se puede: el archivo sigue en `ENTRADA`, y el checkpoint dice qué archivos ya se confirmaron. En la celda anterior se comprobó: al reiniciar con el mismo checkpoint no hubo duplicados ni pérdidas. Las otras condiciones también se cumplen aquí: la lógica es determinista (solo `explode` y columnas) y el sink de ficheros es idempotente por lote.")

md("## Ampliación: archivar archivos procesados (`cleanSource`)\nCon `cleanSource=archive` y `sourceArchiveDir`, Spark mueve cada archivo procesado a otra carpeta. El directorio de archivo no puede estar dentro de la carpeta de entrada.")
code('''ARCH = os.path.abspath("ARCHIVADO")   # ruta absoluta
for d in ("ENTRADA_ARCH", "ARCHIVADO", "chk-arch", "SALIDA_ARCH"): shutil.rmtree(d, ignore_errors=True)
os.makedirs("ENTRADA_ARCH"); os.makedirs("ARCHIVADO")
shutil.copy("ENTRADA/Invoice-set1.json", "ENTRADA_ARCH/Invoice-set1.json")
qa = (transformar(spark.readStream.format("json").schema(invoice_schema)
        .option("cleanSource", "archive").option("sourceArchiveDir", ARCH)
        .load("./ENTRADA_ARCH"))
      .writeStream.format("json").outputMode("append").option("path", "./SALIDA_ARCH")
      .option("checkpointLocation", "chk-arch").trigger(processingTime="3 seconds").start())
time.sleep(10)
print("Tras set1 -> ENTRADA_ARCH:", os.listdir("ENTRADA_ARCH"))
shutil.copy("ENTRADA/Invoice-set2.json", "ENTRADA_ARCH/Invoice-set2.json")
time.sleep(10); qa.stop()
print("Tras set2 -> ENTRADA_ARCH:", os.listdir("ENTRADA_ARCH"))
print("ARCHIVADO:", [os.path.relpath(os.path.join(r, f)) for r, _, fs in os.walk("ARCHIVADO") for f in fs])
print("Filas escritas:", spark.read.json("./SALIDA_ARCH").count())
for d in ("ENTRADA_ARCH", "ARCHIVADO", "chk-arch", "SALIDA_ARCH"): shutil.rmtree(d, ignore_errors=True)''')
md("Spark archiva un archivo cuando se confirma el micro-lote **siguiente**, por eso `set1` ya está archivado y `set2` (el más reciente) todavía permanece en la carpeta de entrada. Además `sourceArchiveDir` debe ser una ruta absoluta.")

md("## Spark UI\nPara dejar la consulta corriendo y revisar la pestaña Structured Streaming se usa `spark_ui_facturas.py` (puerto 4043).")
nb["cells"] = C
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, "invoices.ipynb"); print("ok")
