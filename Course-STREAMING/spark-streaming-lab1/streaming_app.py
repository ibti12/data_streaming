from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round as spark_round

# ============== SPARK SESSION ==============
spark = SparkSession.builder \
    .appName("Streaming Orders Lab") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============== READ STREAM ==============
input_dir = "C:/Users/pc/streaming/spark-data/data/input"

orders_stream = spark.readStream \
    .schema("""
        order_id INT,
        customer_id INT,
        product STRING,
        amount DOUBLE,
        timestamp STRING
    """) \
    .json(input_dir)

print("\nSchema du streaming DataFrame :")
orders_stream.printSchema()

# ============== TRANSFORMATIONS ==============

# Step 1: Filter orders > 100
high_value_orders = orders_stream.filter(col("amount") > 100)

# Step 2: Categorize orders
categorized_orders = high_value_orders.withColumn(
    "order_category",
    when(col("amount") > 300, "Premium")
    .when(col("amount") > 150, "Standard")
    .otherwise("Basic")
)

# Step 3: Add tax column (10%)
orders_with_tax = categorized_orders.withColumn(
    "tax",
    spark_round(col("amount") * 0.10, 2)
)

# Step 4: Add final amount
final_orders = orders_with_tax.withColumn(
    "final_amount",
    spark_round(col("amount") + col("tax"), 2)
).select(
    "order_id", "customer_id", "product",
    "amount", "tax",
    "order_category", "final_amount",
    "timestamp"
)

print("\n============================================================")
print("TRANSFORMATION PIPELINE COMPLETE")
print("============================================================\n")

# ============== WRITE STREAM ==============
query = final_orders.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .option("checkpointLocation", "C:/Users/pc/streaming/spark-data/data/checkpoint/lab1") \
    .start()

print("============================================================")
print("STREAMING QUERY IS NOW RUNNING")
print("============================================================")
print(f"Monitoring folder: {input_dir}")
print("Waiting for new order JSON files...\n")

query.awaitTermination()
