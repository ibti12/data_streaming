from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import col, count, sum, avg, min, max, round, input_file_name
import shutil
import os

# 1️⃣ Créer la session Spark (Windows)
spark = SparkSession.builder \
    .appName("Lab2-MultipleAggregations") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

# Définir le niveau de log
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
checkpoint_dir = r"C:/Users/pc/streaming/Course-STREAMING/spark-streaming-lab2/data/checkpoint/lab2_multiple"

# Supprimer l'ancien checkpoint si nécessaire
if os.path.exists(checkpoint_dir):
    shutil.rmtree(checkpoint_dir)

# 4️⃣ Lire le flux de fichiers JSON
orders_stream = spark.readStream \
    .schema(orders_schema) \
    .json(input_dir) \
    .withColumn("source_file", input_file_name())

print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# 5️⃣ Agrégation: métriques multiples par produit
product_metrics = orders_stream.groupBy("product") \
    .agg(
        count("*").alias("order_count"),
        round(sum("amount"), 2).alias("total_revenue"),
        round(avg("amount"), 2).alias("avg_order_value"),
        sum("quantity").alias("total_quantity"),
        round(min("amount"), 2).alias("min_order"),
        round(max("amount"), 2).alias("max_order")
    )

print("✓ Aggregation created: Multiple metrics per product\n")

# 6️⃣ Écrire le résultat dans la console
query3 = product_metrics.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("numRows", 20) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

print("="*70)
print("QUERY 3: Comprehensive Product Metrics")
print("="*70 + "\n")

# 7️⃣ Maintenir le streaming actif
query3.awaitTermination()
