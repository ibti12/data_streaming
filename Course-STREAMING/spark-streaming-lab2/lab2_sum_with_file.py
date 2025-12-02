from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, round, input_file_name
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

# ------------------------------
# 1️⃣ Créer la session Spark
# ------------------------------
spark = SparkSession.builder \
    .appName("Lab2-SumAggregation-Streaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ------------------------------
# 2️⃣ Définir le schéma
# ------------------------------
orders_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# ------------------------------
# 3️⃣ Lire le flux JSON en streaming
# ------------------------------
input_dir = r"C:/Users/pc/streaming/spark-data/data/input"

orders_stream = spark.readStream \
    .schema(orders_schema) \
    .json(input_dir) \
    .withColumn("source_file", input_file_name())

print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# ------------------------------
# 4️⃣ Agrégation : total des ventes par client
# ------------------------------
sales_per_customer = orders_stream.groupBy("customer_id") \
    .agg(round(sum("amount"), 2).alias("total_sales"))

# ------------------------------
# 5️⃣ Écriture du flux dans la console
# ------------------------------
checkpoint_dir = r"C:/Users/pc/streaming/spark-data/data/checkpoint_lab2"

query = sales_per_customer.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

print("="*60)
print("QUERY: Total Sales Per Customer")
print("="*60 + "\n")

# ------------------------------
# 6️⃣ Maintenir le streaming actif
# ------------------------------
query.awaitTermination()
