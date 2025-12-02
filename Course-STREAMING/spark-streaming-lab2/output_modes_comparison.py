from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import count, sum, round
import shutil
import os

# 1️⃣ Créer la session Spark (Windows)
spark = SparkSession.builder \
    .appName("Lab2-OutputModes") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2️⃣ Définir le schéma
orders_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# 3️⃣ Dossier d'entrée et checkpoint
input_dir = r"C:/Users/pc/streaming/spark-data/data/input"
checkpoint_dir = r"C:/Users/pc/streaming/Course-STREAMING/spark-streaming-lab2/data/checkpoint/lab2_update"

# Supprimer l'ancien checkpoint si nécessaire
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

# 4️⃣ Lire le flux de fichiers JSON
orders_stream = spark.readStream \
    .schema(orders_schema) \
    .option("maxFilesPerTrigger", 1) \
    .json(input_dir)

# 5️⃣ Agrégation: ventes totales par produit
product_sales = orders_stream.groupBy("product") \
    .agg(
        count("*").alias("count"),
        round(sum("amount"), 2).alias("total_sales")
    )

# 6️⃣ Écriture avec mode UPDATE
query_update = product_sales.writeStream \
    .format("console") \
    .outputMode("update") \
    .option("truncate", False) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

print("="*60)
print("Output Mode: UPDATE")
print("Only shows rows that changed in this batch")
print("="*60 + "\n")

# 7️⃣ Maintenir le streaming actif
query_update.awaitTermination()
