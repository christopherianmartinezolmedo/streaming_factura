"""Streaming de facturas continuo sobre ENTRADA/. Spark UI en http://localhost:4043
Para simular nuevas facturas: mover archivos de DATOS_TMP/ a ENTRADA/ (el trigger es de 10 s)."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from pyspark.sql.types import *

spark = (SparkSession.builder.master("local[2]").appName("Facturas-UI")
         .config("spark.ui.port", "4043").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
esquema = StructType([
    StructField("InvoiceNumber", StringType()), StructField("CreatedTime", StringType()),
    StructField("StoreID", StringType()), StructField("PosID", StringType()),
    StructField("CustomerType", StringType()), StructField("PaymentMethod", StringType()),
    StructField("DeliveryType", StringType()),
    StructField("InvoiceLineItems", ArrayType(StructType([
        StructField("ItemCode", StringType()), StructField("ItemDescription", StringType()),
        StructField("ItemPrice", DoubleType()), StructField("ItemQty", IntegerType()),
        StructField("TotalValue", DoubleType())])))])
raw = spark.readStream.format("json").schema(esquema).option("maxFilesPerTrigger", 1).load("./ENTRADA")
e = raw.selectExpr("InvoiceNumber", "CreatedTime", "StoreID", "PosID", "CustomerType",
                   "PaymentMethod", "DeliveryType", "explode(InvoiceLineItems) as LineItem")
limpio = (e.withColumn("ItemCode", expr("LineItem.ItemCode")).withColumn("ItemDescription", expr("LineItem.ItemDescription"))
           .withColumn("ItemPrice", expr("LineItem.ItemPrice")).withColumn("ItemQty", expr("LineItem.ItemQty"))
           .withColumn("TotalValue", expr("LineItem.TotalValue")).drop("LineItem"))
q = (limpio.writeStream.format("json").queryName("Facturas Writer").outputMode("append")
     .option("path", "./SALIDA_UI").option("checkpointLocation", "chk-ui")
     .trigger(processingTime="10 seconds").start())
print("Spark UI lista en http://localhost:4043 (pestana Structured Streaming)", flush=True)
q.awaitTermination()
