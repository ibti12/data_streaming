# lab2_sum_with_file_windows.py

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import sum, round, input_file_name

# 1️⃣ Créer la session Spark (Windows)
spark = SparkSession.builder \
    .appName("Lab2-SumAggregation") \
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

# 3️⃣ Lire le flux de fichiers JSON
input_dir = r"C:/Users/pc/streaming/spark-data/data/input"

orders_stream = spark.readStream \
    .schema(orders_schema) \
    .json(input_dir) \
    .withColumn("source_file", input_file_name())

print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# 4️⃣ Afficher le schéma
print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# 5️⃣ Agrégation: total des ventes par client
sales_per_customer = orders_stream.groupBy("customer_id") \
    .agg(
        round(sum("amount"), 2).alias("total_sales")
    )

print("Aggregation created: Total sales per customer\n")

# 6️⃣ Écrire le résultat dans la console
checkpoint_dir = r"C:/Users/pc/streaming/Course-STREAMING/spark-streaming-lab2/data/checkpoint/lab2_sum"

query2 = sales_per_customer.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

print("="*60)
print("QUERY 2: Total Sales Per Customer")
print("="*60 + "\n")

# 7️⃣ Maintenir le streaming actif
query2.awaitTermination()
