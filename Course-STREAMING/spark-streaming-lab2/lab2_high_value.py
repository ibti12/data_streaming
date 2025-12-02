from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from pyspark.sql.functions import col, sum as spark_sum, count, round as spark_round, when, input_file_name

# -------------------------------
# 1️⃣ Créer la session Spark
# -------------------------------
spark = SparkSession.builder \
    .appName("Lab2-StreamingHighValue") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# -------------------------------
# 2️⃣ Définir le schéma
# -------------------------------
orders_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# -------------------------------
# 3️⃣ Lire le flux de fichiers JSON
# -------------------------------
input_dir = r"C:/Users/pc/streaming/spark-data/data/input"

orders_stream = spark.readStream \
    .schema(orders_schema) \
    .json(input_dir) \
    .withColumn("source_file", input_file_name())

print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# -------------------------------
# 4️⃣ Filtrer les commandes > $500 (pré-agrégation)
# -------------------------------
high_value_orders = orders_stream.filter(col("amount") > 500)
high_value_metrics = high_value_orders.groupBy("product") \
    .agg(
        count("*").alias("high_value_count"),
        spark_round(spark_sum("amount"), 2).alias("high_value_revenue")
    )

# -------------------------------
# 5️⃣ Agrégation par client pour segmentation
# -------------------------------
sales_per_customer = orders_stream.groupBy("customer_id") \
    .agg(spark_round(spark_sum("amount"), 2).alias("total_sales"))

customer_segments = sales_per_customer.withColumn(
    "segment",
    when(col("total_sales") > 5000, "VIP")
    .when(col("total_sales") >= 1000, "Regular")
    .otherwise("New")
)

# -------------------------------
# 6️⃣ Agrégation par produit pour revenue per item
# -------------------------------
product_metrics = orders_stream.groupBy("product") \
    .agg(
        spark_round(spark_sum("amount"), 2).alias("total_revenue"),
        spark_sum("quantity").alias("total_quantity")
    )

product_metrics = product_metrics.withColumn(
    "revenue_per_item",
    spark_round(col("total_revenue") / col("total_quantity"), 2)
)

# -------------------------------
# 7️⃣ Écriture des résultats en console
# -------------------------------
checkpoint_dir_base = r"C:/Users/pc/streaming/Course-STREAMING/spark-streaming-lab2/checkpoint"

query_high_value = high_value_metrics.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", f"{checkpoint_dir_base}/high_value") \
    .start()

query_customer_segment = customer_segments.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", f"{checkpoint_dir_base}/customer_segment") \
    .start()

query_product_metrics = product_metrics.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", f"{checkpoint_dir_base}/product_metrics") \
    .start()

print("Streaming actif. Les résultats vont apparaître dès que les fichiers JSON sont générés...\n")

# -------------------------------
# 8️⃣ Maintenir le streaming actif
# -------------------------------
spark.streams.awaitAnyTermination()
